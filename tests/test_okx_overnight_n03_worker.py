"""Tiny synthetic worker contracts; no codec, Docker, ACL grant or release."""
import copy
import hashlib
import math
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from tools.okx_overnight import n03_worker as n


class N03WorkerTests(unittest.TestCase):
    def registration(self):
        return dict(phase_cpu_start_seconds=10,cpu_seconds_debit=180,read_bytes_debit=64*n.MIB,
            metadata_output_bytes_debit=128*n.MIB,deadline_epoch=n.a.ACTIVATED+1800)

    def resources(self,reg=None,**changes):
        args=dict(now=n.a.ACTIVATED+10,phase_cpu=20,self_rchar=1024,logical_reads=2048,metadata_bytes=4096)
        args.update(changes);return n.resources(reg or self.registration(),**args)

    def test_native_and_worker_cpu_share_one_monotonic_counter(self):
        result=self.resources();self.assertEqual(result['cpu_seconds_charged'],190)
        with self.assertRaisesRegex(QualificationError,'COUNTER_CANNOT_RESET'):self.resources(phase_cpu=9)

    def test_disjoint_child_and_own_reads_are_added_not_maxed_or_refunded(self):
        self.assertEqual(self.resources()['read_bytes_charged'],64*n.MIB+1024+2048)
        self.assertIn('PLUS_NONREFUNDABLE',self.resources()['read_basis'])
        with self.assertRaises(QualificationError):self.resources(self_rchar=70*n.a.GIB,logical_reads=60*n.a.GIB)

    def test_finalization_cpu_wall_output_and_read_caps_fail_closed(self):
        for args in (dict(now=self.registration()['deadline_epoch']-60),dict(phase_cpu=1570),
                     dict(metadata_bytes=376*n.MIB),dict(self_rchar=128*n.a.GIB)):
            with self.subTest(args=args),self.assertRaises(QualificationError):self.resources(**args)

    def test_nan_inf_boolean_and_negative_observations_do_not_become_zero(self):
        for key in ('now','phase_cpu','self_rchar','logical_reads','metadata_bytes'):
            for value in (math.nan,math.inf,-1,True):
                with self.subTest(key=key,value=value),self.assertRaises(QualificationError):self.resources(**{key:value})

    def test_metadata_excludes_only_exact_same_inode_canonical_payloads(self):
        with tempfile.TemporaryDirectory(prefix='hmd-n03-fixture-') as directory:
            root=Path(directory);bulk=root/'bulk';run=root/'run';run.mkdir();bulk.mkdir()
            source=root/'accepted';source.mkdir();part=source/'part-00000001.parquet';part.write_bytes(b'fixture-only')
            target=bulk/'a1/shadow'/n.PREFIX;target.mkdir(parents=True)
            (target/part.name).hardlink_to(part)
            metadata=bulk/'report.json';metadata.write_bytes(b'{}')
            receipt=run/'n03-a1-note.json';receipt.write_bytes(b'{}')
            expected=sum(max(p.stat().st_size,p.stat().st_blocks*512) for p in (metadata,receipt))
            self.assertEqual(n.metadata_bytes(bulk,root/'unpublished',source,run=run),expected)
            # A suffix is not provenance: a copied/unrecognised part is not
            # silently excluded as if it were accepted canonical data.
            (target/'part-00000002.parquet').write_bytes(b'not-an-accepted-inode')
            with self.assertRaisesRegex(QualificationError,'ACCEPTED_A1_PAYLOAD_INODE'):
                n.metadata_bytes(bulk,root/'unpublished',source,run=run)

    def test_metadata_never_follows_multiple_transient_directory_links(self):
        with tempfile.TemporaryDirectory(prefix='hmd-n03-fixture-') as directory:
            root=Path(directory);bulk=root/'bulk';bulk.mkdir();run=root/'run';run.mkdir()
            temporary=bulk/'_tmp';temporary.mkdir();external=root/'outside';external.mkdir()
            (external/'not-in-packet').write_bytes(b'x')
            for name in ('a','b'):(temporary/name).symlink_to(external,target_is_directory=True)
            self.assertEqual(n.metadata_bytes(bulk,root/'absent',root/'accepted',run=run),0)
            (bulk/'unexpected-link').symlink_to(external,target_is_directory=True)
            with self.assertRaisesRegex(QualificationError,'DIRECTORY_SYMLINK'):
                n.metadata_bytes(bulk,root/'absent',root/'accepted',run=run)

    def request_receipt(self,mode='endpoint',username='thanhvuong'):
        cases=[dict(kind='trades',instrument='ETH-USD-'+str(i),bar=None,start_ms=1,end_ms=2,coverage_rows=i+1)
            for i in range(8)] if mode=='endpoint' else []
        params=dict(mode=mode,username=username,uid=1001 if username=='thanhvuong' else 1000,
            snapshot_sha256='a'*64,artifact_sha256='b'*64,cases=cases)
        user=dict(gid=params['uid'],groups=[1001,996] if username=='thanhvuong' else [27,1000])
        user['groups'].sort();unit=n.contract.NAME+'a1-'+mode+'-'+username
        request=dict(unit=unit,user=user,params=params)
        security=dict(status='ACTUAL_NATIVE_UNIT_AND_AGGREGATE_SECURITY_VERIFIED',unit=unit+'.service',
            phase_cgroup=n.contract.CGROUP,aggregate_cpus=1,aggregate_memory_bytes=2*n.a.GIB,
            swap_bytes=0,network_interfaces=['lo'],no_new_privileges=True,all_capabilities_dropped=True)
        probe=dict(status='ACTUAL_USER_PROBE_PASS_NOT_N03_COMPLETION',mode=mode,username=username,uid=params['uid'],
            gid=user['gid'],groups=user['groups'],reader_snapshot_sha256='a'*64,artifact_sha256='b'*64,
            security=security,codec_versions={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'},
            own_pool='/home/'+username+'/pool_alpha',own_venv='/home/'+username+'/pool_alpha/.venv',
            environment_changed=False,network_requests=0,manifest_changed=0,raw_deleted=0,
            native_write_and_private_denials_tested=username=='thanhvuong',cpu_seconds=1,wall_seconds=2,
            read_rchar_bytes=4096,queries=[dict(kind=c['kind'],instrument=c['instrument'],bar=c['bar'],
                coverage_rows=c['coverage_rows'],page_rows=1,page_bytes=256,cursor_resumed=False) for c in cases])
        receipt=dict(registration_sha256='c'*64,request_sha256=hashlib.sha256(encoded(request)).hexdigest(),
            returncode=0,unit=unit,probe=probe)
        return request,receipt

    def test_exact_actual_both_user_modes_not_publication_alone(self):
        for mode in ('acl','endpoint'):
            for user in ('bobby','thanhvuong'):
                request,receipt=self.request_receipt(mode,user)
                self.assertIs(n.probe_report(receipt,request,registration_sha256='c'*64),receipt['probe'])

    def test_success_label_cannot_hide_wrong_groups_caps_versions_or_environment(self):
        request,receipt=self.request_receipt()
        for key,value in (('groups',[1001]),('codec_versions',{}),('own_venv','/home/bobby/pool_alpha/.venv'),
                          ('environment_changed',True),('native_write_and_private_denials_tested',False)):
            altered=copy.deepcopy(receipt);altered['probe'][key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):
                n.probe_report(altered,request,registration_sha256='c'*64)
        receipt['probe']['security']['swap_bytes']=1
        with self.assertRaises(QualificationError):n.probe_report(receipt,request,registration_sha256='c'*64)

    def test_all_eight_query_identities_counts_and_owned_page_bounds_required(self):
        request,receipt=self.request_receipt()
        for key,value in (('instrument','BTC-USDT'),('coverage_rows',0),('page_rows',17),('page_bytes',262145),('cursor_resumed',1)):
            altered=copy.deepcopy(receipt);altered['probe']['queries'][0][key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):
                n.probe_report(altered,request,registration_sha256='c'*64)

    def test_unpinned_nonzero_exit_missing_queries_and_unknown_costs_are_not_pass(self):
        request,receipt=self.request_receipt()
        variants=[]
        for key,value in (('returncode',1),('registration_sha256','d'*64),('request_sha256','d'*64)):
            changed=copy.deepcopy(receipt);changed[key]=value;variants.append(changed)
        for key,value in (('cpu_seconds',math.nan),('read_rchar_bytes',None),('wall_seconds',111),('queries',[])):
            changed=copy.deepcopy(receipt);changed['probe'][key]=value;variants.append(changed)
        for changed in variants:
            with self.assertRaises(QualificationError):n.probe_report(changed,request,registration_sha256='c'*64)


if __name__=='__main__':unittest.main()
