"""Tiny synthetic publication metadata fixtures, NEVER production acceptance."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from loaders.okx_snapshot_catalog import scan_catalog,SnapshotUnavailable
from tests.test_storage_manifest import manifest
from tools.okx_overnight import n03_projection as n

P='crypto/okx/nonbook_history/version=v1/snapshot=20261113Nv1'


class N03ProjectionTests(unittest.TestCase):
    def fixture(self):
        reg=dict(phase='N02',attempt='a1',phase_started_epoch=100,deadline_epoch=10900,
            phase_activation_sha256='a'*64,manifest_sha256='b'*64,readiness=dict(rows=1000,files=248))
        candidate=dict(status='PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE',contract=n.CONTRACT,dataset_id=n.DATASET_ID,
            numeric_profile=n.NONBOOK_NUMERIC_PROFILE,source_rows=260206,rows=260200,parts=1000,
            gap_buckets=0,conflicting_revisions=0,expected_intervals=6,expected_intervals_complete=True,
            same_value_duplicates=6,consumer_released=False,source_proof_verified=False,
            index=dict(path=P+'/index.sqlite',sha256='c'*64,bytes=65536),quality=['SYNTHETIC_FIXTURE_NOT_MARKET_DATA'])
        queries=[dict(series_density=density,span_ms=span,exact_rows_compared=1024,owned_rows_peak=512,
            owned_bytes_peak=65536,cursor_pages=2,cursor_resume_tested=True,matching_rows=1024) for density in ('dense','sparse')
            for span in (300000,3600000,86400000)]
        result=dict(status='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS',phase='N02',attempt='a1',
            candidate_relative='a1/shadow/'+P+'/candidate.json',acceptance=candidate,
            source_proof_verified=True,all248_raw_ledger_part_hashes_verified=True,manifest_unchanged=True,
            prior_budgets_reset=False,consumer_released=False,network_requests=0,raw_deleted=0,
            native_overlaps=[dict(logical_file_key=f'{value:064x}') for value in range(8)],
            lifecycle=[dict(inst_type=kind,native_readback=True) for kind in ('OPTION','FUTURES')],
            measurement=dict(status='FIT_FOR_FULL_A1_WITHIN_CAPS_NOT_ACCEPTANCE'),
            existing_reference=dict(new_reference_capture=False,coverage=dict(intervals=[{},{}],continuous_between_intervals=False)),
            benchmark=dict(status='PRIVATE_A1_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLICATION',queries=queries))
        return reg,candidate,result

    def arguments(self,reg=None,candidate=None,result=None):
        defaults=self.fixture();reg=reg or defaults[0];candidate=candidate or defaults[1];result=result or defaults[2]
        reg_raw=encoded(reg);candidate_raw=encoded(candidate)
        result=dict(result,acceptance=candidate,registration_sha256=n.digest(reg_raw),candidate_sha256=n.digest(candidate_raw))
        result_raw=encoded(result)
        completion=dict(status='N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS',result_sha256=n.digest(result_raw),
            candidate_sha256=n.digest(candidate_raw),consumer_released=False,network_requests=0,raw_deleted=0,
            terminal=dict(status='A1_CLEAN_EXIT_REQUIRES_RESULT_AND_COST_RECONCILIATION',started_epoch=200,finished_epoch=1000),
            phase_activation_sha256=reg['phase_activation_sha256'],manifest_sha256=reg['manifest_sha256'],
            candidate_relative=result['candidate_relative'])
        return dict(completion=completion,result_bytes=result_raw,candidate_bytes=candidate_raw,
            registration_bytes=reg_raw,qualification_path=P+'/qualification.json')

    def test_hash_linked_projection_remains_private_and_preserves_numeric_payload_index(self):
        args=self.arguments();before=copy.deepcopy(args);projected=n.a1_projection(**args)
        self.assertEqual(args,before);self.assertFalse(projected['consumer_released'])
        self.assertFalse(projected['manifest_changed']);self.assertEqual(projected['raw_deleted'],0)
        public=json.loads(projected['descriptor_bytes']);proof=json.loads(projected['qualification_bytes'])
        self.assertEqual(public['status'],'ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT')
        self.assertEqual(public['index'],self.fixture()[1]['index'])
        self.assertEqual(public['numeric_profile'],n.NONBOOK_NUMERIC_PROFILE)
        self.assertEqual(public['qualification_reference']['sha256'],n.digest(projected['qualification_bytes']))
        self.assertFalse(proof['consumer_released']);self.assertNotIn('/srv/',projected['qualification_bytes'].decode())

    def test_mutable_progress_or_changed_bytes_cannot_substitute_for_frozen_a1(self):
        args=self.arguments()
        for field in ('result_bytes','candidate_bytes','registration_bytes'):
            changed=copy.deepcopy(args);changed[field]+=b'\n'
            with self.assertRaises(QualificationError):n.a1_projection(**changed)
        for field,value in [('status','RUNNING_PRIVATE_A1'),('consumer_released',True),('network_requests',1)]:
            changed=copy.deepcopy(args);changed['completion'][field]=value
            with self.assertRaises(QualificationError):n.a1_projection(**changed)
        args['completion']['terminal']['finished_epoch']=12000
        with self.assertRaises(QualificationError):n.a1_projection(**args)

    def test_same_rehashed_but_partial_wrong_schema_gap_or_conflict_still_blocked(self):
        reg,candidate,result=self.fixture()
        for field,value in [('rows',0),('source_rows',1),('gap_buckets',1),('conflicting_revisions',1),
            ('expected_intervals_complete',False),('source_proof_verified',True),
            ('same_value_duplicates',0),('same_value_duplicates',True),
            ('numeric_profile','decimal128_rates24_prices18')]:
            changed=dict(candidate,**{field:value})
            with self.assertRaises(QualificationError):
                n.a1_projection(**self.arguments(reg,changed,result))

    def test_native_and_all_query_proofs_required_not_only_green_status(self):
        reg,candidate,result=self.fixture();variants=[]
        changed=copy.deepcopy(result);changed['native_overlaps'].pop();variants.append(changed)
        changed=copy.deepcopy(result);changed['native_overlaps'][0]=changed['native_overlaps'][1];variants.append(changed)
        changed=copy.deepcopy(result);changed['lifecycle'][0]['native_readback']=False;variants.append(changed)
        changed=copy.deepcopy(result);changed['benchmark']['queries'].pop();variants.append(changed)
        changed=copy.deepcopy(result);changed['benchmark']['queries'][0]['cursor_resume_tested']=False;variants.append(changed)
        changed=copy.deepcopy(result);changed['existing_reference']['coverage']['continuous_between_intervals']=True;variants.append(changed)
        changed=copy.deepcopy(result);changed['all248_raw_ledger_part_hashes_verified']=False;variants.append(changed)
        for changed in variants:
            with self.assertRaises(QualificationError):n.a1_projection(**self.arguments(reg,candidate,changed))

    def test_qualification_index_escape_or_index_cap_never_creates_output(self):
        reg,candidate,result=self.fixture()
        for index in (dict(candidate['index'],path='../private/index.sqlite'),
            dict(candidate['index'],bytes=256*n.MIB+1)):
            with self.assertRaises((QualificationError,SnapshotUnavailable)):
                n.a1_projection(**self.arguments(reg,dict(candidate,index=index),result))
        args=self.arguments();args['qualification_path']='elsewhere/qualification.json'
        with self.assertRaises(QualificationError):n.a1_projection(**args)

    def references(self):
        snapshot=dict(path=P+'/release.json',sha256='d'*64)
        wheel=dict(path=P+'/primus_historical_market_data-0.1.0rc11-py3-none-any.whl',sha256='e'*64,version='0.1.0rc11')
        raw,catalogue=n.initial_catalogue(snapshot,path=P+'/snapshots.jsonl')
        return snapshot,wheel,raw,catalogue

    def test_initial_catalogue_hashes_full_header_and_one_snapshot_no_private_state(self):
        snapshot,wheel,raw,catalogue=self.references()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/catalogue['path'];path.parent.mkdir(parents=True);path.write_bytes(raw)
            seen=[];actual=scan_catalog(root,catalogue,dataset_id=n.DATASET_ID,contract=n.CONTRACT,visit=seen.append)
            self.assertEqual(seen,[snapshot]);self.assertEqual(actual['entries'],1)
            path.write_bytes(raw+b'\n')
            with self.assertRaises(SnapshotUnavailable):
                scan_catalog(root,catalogue,dataset_id=n.DATASET_ID,contract=n.CONTRACT)

    def call(self,prior,**changes):
        snapshot,wheel,_,catalogue=self.references()
        args=dict(snapshot_reference=snapshot,catalogue_reference=catalogue,wheel=wheel,stamp='2026-11-13T05:00:00Z')
        args.update(changes);return n.additive_manifest(prior,**args)

    def test_exact_one_addition_keeps_every_legacy_entry_build_policy_and_input(self):
        prior=manifest();before=copy.deepcopy(prior);proposed=self.call(prior)
        self.assertEqual(prior,before);self.assertEqual(proposed['datasets'][:-1],prior['datasets'])
        self.assertEqual(len(proposed['datasets']),len(prior['datasets'])+1)
        self.assertEqual(proposed['datasets'][-1]['dataset_id'],n.DATASET_ID)
        self.assertEqual(proposed['build'],prior['build']);self.assertEqual(proposed['git'],prior['git'])
        self.assertEqual(proposed['storage']['supported_loader_contract_versions'],['hmd-loader-v1',n.CONTRACT])
        for key in prior.keys()-{'updated_at','datasets','storage'}:self.assertEqual(proposed[key],prior[key])

    def test_no_republication_wheel_mismatch_or_catalogue_prefix_escape(self):
        with self.assertRaisesRegex(QualificationError,'NO_REPUBLICATION'):self.call(self.call(manifest()))
        snapshot,wheel,_,catalogue=self.references()
        for changed in (dict(wheel,version='0.1.0rc12'),dict(wheel,path='../reader.whl'),
            dict(wheel,path='other/'+Path(wheel['path']).name)):
            with self.assertRaises((QualificationError,SnapshotUnavailable)):
                self.call(manifest(),wheel=changed)
        with self.assertRaises(QualificationError):
            n.initial_catalogue(snapshot,path='other/snapshots.jsonl')
        with self.assertRaisesRegex(QualificationError,'CONTENT_BINDING'):
            self.call(manifest(),catalogue_reference=dict(catalogue,sha256='f'*64))


if __name__=='__main__':unittest.main()
