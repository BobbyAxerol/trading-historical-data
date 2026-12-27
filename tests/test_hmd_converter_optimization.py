"""Tiny offline tests of the optimization control and R source amendment."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch


REPO=Path(__file__).resolve().parents[1]
def module(name,relative):
    spec=importlib.util.spec_from_file_location(name,REPO/relative)
    result=importlib.util.module_from_spec(spec);spec.loader.exec_module(result)
    return result


m=module('optimization_controls','tools/optimize_okx_derivatives30_20261111.py')
r=module('optimization_release','tools/release_okx_derivatives30.py')


class ControlTests(unittest.TestCase):
    def test_root_debit_restores_only_three_mutable_collector_files(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            for name in ('ledger.json','attempt-result.json','progress.json','grant.json'):
                (root/name).write_text('{}')
            with patch.object(m,'ROOT',root),patch.object(m.os,'chown') as owner,patch.object(m.os,'chmod') as mode:
                m.restore_collector_metadata_owner()
            expected=[root/n for n in ('ledger.json','attempt-result.json','progress.json')]
            self.assertEqual([c.args for c in owner.call_args_list],[(p,1000,1000) for p in expected])
            self.assertEqual([c.args for c in mode.call_args_list],[(p,0o640) for p in expected])

    def probe_fixture(self):
        info=dict(Name='/primus-hmd-okx-optimization-check-20261111-v2',Image=m.IMAGE,
            Args=['-I','-B','/output/'+m.NAME+'/bootstrap.py','check'],
            State=dict(Status='exited',Running=False,OOMKilled=False,Dead=False,ExitCode=0,Error='',
                StartedAt='2026-11-11T03:56:57.739604271Z',FinishedAt='2026-11-11T03:57:49.127031731Z'),
            Config=dict(User='1000:1000',Entrypoint=['python']),
            HostConfig=dict(NanoCpus=2_000_000_000,Memory=2*1024**3,MemorySwap=2*1024**3,
                PidsLimit=128,NetworkMode='none',ReadonlyRootfs=True,CapDrop=['ALL'],
                SecurityOpt=['no-new-privileges'],RestartPolicy=dict(Name='no'),
                Tmpfs={'/tmp':'rw,exec,nosuid,size=768m'}),Mounts=[])
        for source,target,rw in [(m.ROOT,'/output',False),(m.FOLDER/'check','/check',True),
            (m.RUNTIME/'state/okx_historical','/input',False),
            (m.RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse','/wheelhouse',False)]:
            info['Mounts'].append(dict(Type='bind',Source=str(source),Destination=target,RW=rw))
        tests=dict(passed=True,tests=76,failures=0,errors=0,skipped=0)
        benchmark=dict(status='BOUNDED_EQUIVALENCE_BENCHMARK_PASS',expanded_read_bytes=107694080,
            files_rewritten=0,new_provider_requests=0,shared_manifest_written=False,
            samples=[dict(family=f,rows=100000,all_groups_equal=True,all_native_audits_equal=True,
                exact_parquet_bytes_equal=True) for f in ('ETH-USD-futureschain','ETH-USD-optionchain')])
        return info,tests,benchmark

    def test_post_exit_proof_honestly_records_cpu_unknown_and_full_debit(self):
        proof=m.probe_exit_proof(*self.probe_fixture())
        self.assertAlmostEqual(proof['wall_seconds'],51.387427)
        self.assertIsNone(proof['sampled_cpu_seconds'])
        self.assertFalse(proof['continuous_supervisor_receipt_available'])
        self.assertEqual(proof['conservative_cpu_debit'],600)

    def test_unclean_or_changed_probe_never_attested(self):
        for section,key,value in [('State','OOMKilled',True),('State','ExitCode',137),
            ('State','Running',True),('HostConfig','Memory',4*1024**3),
            ('HostConfig','NetworkMode','bridge'),('Config','User','root'),
            ('State','FinishedAt','2026-11-11T04:56:57Z')]:
            args=self.probe_fixture();args[0][section][key]=value
            with self.assertRaises(RuntimeError):m.probe_exit_proof(*args)
        args=self.probe_fixture();args[0]['Mounts'][0]['RW']=True
        with self.assertRaises(RuntimeError):m.probe_exit_proof(*args)

    def test_skips_and_equivalence_failures_never_attested(self):
        args=self.probe_fixture();args[1]['skipped']=1
        with self.assertRaises(RuntimeError):m.probe_exit_proof(*args)
        args=self.probe_fixture();args[2]['samples'][0]['exact_parquet_bytes_equal']=False
        with self.assertRaises(RuntimeError):m.probe_exit_proof(*args)

    def test_exact_owner_r_pin_pair_and_metadata_only_rule(self):
        from tests.test_okx_checkpoint_leases import CheckpointLeaseTests
        before,after,audit=CheckpointLeaseTests().fixture()
        previous=json.dumps(before).encode();current=json.dumps(after).encode()
        with patch.object(m,'R_OLD',hashlib.sha256(previous).hexdigest()), \
             patch.object(m,'R_NEW',hashlib.sha256(current).hexdigest()):
            self.assertFalse(m.r_pin_proof(previous,current,audit)['canonical_manifest_written'])
            with self.assertRaises(RuntimeError):m.r_pin_proof(previous,current+b' ',audit)
            with self.assertRaises((RuntimeError,ValueError)):m.r_pin_proof(previous,current,b'bad audit')
        changed=copy.deepcopy(after);changed['datasets'][1]['schema']='changed'
        current=json.dumps(changed).encode()
        with patch.object(m,'R_OLD',hashlib.sha256(previous).hexdigest()), \
             patch.object(m,'R_NEW',hashlib.sha256(current).hexdigest()):
            with self.assertRaises(RuntimeError):m.r_pin_proof(previous,current,audit)

    def test_stop_uses_new_source_but_original_checkpoint_grant(self):
        body=m.optimized_stop_source((REPO/'tools/hmd_volume_resume_stop.py').read_text())
        self.assertIn("NAME='"+m.NAME+"'",body)
        self.assertIn("name='"+m.NAME+"'",body)
        self.assertIn("(r/'checkpoint-orchestration-20261110.json').read_bytes()",body)
        self.assertNotIn("(r/(name+'.json')).read_bytes()",body)
        self.assertNotIn("docker('stop'",body);self.assertNotIn("docker('kill'",body)
        scope={'__name__':'synthetic_stop'};exec(compile(body,'synthetic_stop','exec'),scope)
        name='primus-hmd-okx-derivatives30-volume-20261110-a14'
        info=dict(Name='/'+name,Image=m.IMAGE,Config=dict(User='1000:1000'),
            Args=['-I','-B','/output/'+m.NAME+'/bootstrap.py','run'])
        scope['valid_target'](dict(container=name),info)
        for key,value in [('Image','wrong'),('Args',['run']),('Name','/portal')]:
            changed=copy.deepcopy(info);changed[key]=value
            with self.assertRaises(RuntimeError):scope['valid_target'](dict(container=name),changed)

    def test_changed_stop_template_rejected(self):
        with self.assertRaises(RuntimeError):m.optimized_stop_source('pass')

    def test_grant_rejects_pin_and_scope_drift(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);(root/'proof').write_text('exact')
            grant=dict(prior_source_sha256=m.OLD_SHA,no_scope_budget_change=True,
                pins={'proof':m.sha(root/'proof')})
            with patch.object(m,'FOLDER',root):
                (root/'grant.json').write_text(json.dumps(grant));self.assertEqual(m.validate_grant(),grant)
                (root/'proof').write_text('changed')
                with self.assertRaises(RuntimeError):m.validate_grant()
                (root/'proof').write_text('exact');grant['no_scope_budget_change']=False
                (root/'grant.json').write_text(json.dumps(grant))
                with self.assertRaises(RuntimeError):m.validate_grant()


class SourceAdmissionTests(unittest.TestCase):
    def fixture(self,root):
        folder=root/m.NAME;folder.mkdir()
        (folder/'check').mkdir();(folder/'source.zip').write_bytes(b'exact-reviewed-source')
        source=m.sha(folder/'source.zip')
        proof=dict(status='MATCHING_SOURCE_OPTIMIZATION_PROBE_PASS',source_sha256=source,
            tests=dict(passed=True,skipped=0))
        (folder/'check/probe.json').write_text(json.dumps(proof))
        grant=dict(status='OWNER_APPROVED_SAME60_OPTIMIZATION_20261111',prior_source_sha256=m.OLD_SHA,
            no_scope_budget_change=True,source_sha256=source,measured_speedup=1.25,
            pins={n:m.sha(folder/n) for n in ('source.zip','check/probe.json')})
        (folder/'grant.json').write_text(json.dumps(grant))
        control=SimpleNamespace(is_file=lambda:True,is_symlink=lambda:False,
            stat=lambda:SimpleNamespace(st_uid=0,st_mode=0o640),
            read_text=lambda:json.dumps(dict(grant_sha256=m.sha(folder/'grant.json'))))
        return folder,grant,control,dict(source_sha256=source)

    def test_original_and_exact_optimized_source_admitted(self):
        r.accepted_converter_source(dict(source_sha256=m.OLD_SHA))
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);folder,grant,control,spec=self.fixture(root)
            with patch.object(r,'CANDIDATE',root),patch.object(r,'Path',return_value=control):
                r.accepted_converter_source(spec)

    def test_unreviewed_source_or_changed_proof_refused(self):
        from collectors.okx.derivative_release import ReleaseReadinessError
        for change in ('source','scope','speed','proof','owner','writable','symlink'):
            with self.subTest(change=change),tempfile.TemporaryDirectory() as temp:
                root=Path(temp);folder,grant,control,spec=self.fixture(root)
                if change=='source':spec['source_sha256']='unreviewed'
                elif change=='scope':grant['no_scope_budget_change']=False
                elif change=='speed':grant['measured_speedup']=1.01
                elif change=='proof':(folder/'check/probe.json').write_text('{}')
                elif change=='owner':control.stat=lambda:SimpleNamespace(st_uid=1000,st_mode=0o640)
                elif change=='writable':control.stat=lambda:SimpleNamespace(st_uid=0,st_mode=0o660)
                elif change=='symlink':control.is_symlink=lambda:True
                if change in ('scope','speed'):(folder/'grant.json').write_text(json.dumps(grant))
                with patch.object(r,'CANDIDATE',root),patch.object(r,'Path',return_value=control):
                    with self.assertRaises(ReleaseReadinessError):r.accepted_converter_source(spec)


if __name__=='__main__':unittest.main()
