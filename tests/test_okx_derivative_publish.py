"""Packet R synthetic-only destructive tests under TemporaryDirectory."""
import contextlib
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import unittest
from unittest.mock import patch
import zipfile

from collectors.okx.derivative_publish import (
    REQUIRED_READER, acceptance_ready, plan_digest, prepare_plan, publish,
    reader_artifact, stage_release, verify_stage,
)
from collectors.okx.derivative_qualification import public_smokes
from collectors.okx.derivative_release import ReleaseReadinessError
from collectors.okx.numeric_archive import atomic_json, sha
from loaders.okx_derivative_books import DATASET_ID
from storage_manifest import read_release_manifest,write_release_manifest
from tests import test_okx_derivative_release as preparation


class PublishTests(unittest.TestCase):
    setUpClass=classmethod(preparation.ReleasePreparationTests.setUpClass.__func__)
    tearDownClass=classmethod(preparation.ReleasePreparationTests.tearDownClass.__func__)
    setUp=preparation.ReleasePreparationTests.setUp

    def setup_plan(self):
        self.wheel=self.root/'primus_historical_market_data-0.1.0rc8-py3-none-any.whl'
        with zipfile.ZipFile(self.wheel,'w') as z:
            for name in REQUIRED_READER:z.writestr(name,b'# synthetic artifact; never installed\n')
            z.writestr('primus_historical_market_data-0.1.0rc8.dist-info/METADATA','Metadata-Version: 2.1\nVersion: 0.1.0rc8\n')
        artifact=reader_artifact(self.wheel,sha(self.wheel))
        self.plan=prepare_plan(self.source,self.previous,release_id='fixture-R',
                               planned_at='2026-11-11T00:00:00Z',artifact=artifact)
        self.shadow=self.root/'shadow';self.storage=self.root/'storage'
        write_release_manifest(self.storage,self.previous)
        self.before=sha(self.storage/'_primus_metadata/release_manifest.json')
        return artifact

    def stage(self):
        self.setup_plan();stage_release(self.source,self.shadow,self.plan,self.wheel,guard=lambda:None)
        report=verify_stage(self.shadow,self.plan,guard=lambda:None)
        report.update(status='R_INSTALLED_SHADOW_ACCEPTANCE_PASS',installed_reader_verified=True,
                      legacy_tests_passed=True,skipped=0,public_reader_smokes=public_smokes(self.shadow,guard=lambda:None))
        self.report=report

    def promote(self,**overrides):
        args=dict(expected_manifest_sha256=self.before,guard=lambda:None,grant_readers=lambda *a:None,
                  prerelease_reader_check=lambda *a:None);args.update(overrides)
        return publish(self.shadow,self.source,self.storage,self.plan,self.report,**args)

    def test_exact_wheel_hash_required_modules_and_version(self):
        a=self.setup_plan();self.assertEqual(a['version'],'0.1.0rc8');self.assertFalse(a['consumer_environment_modified'])
        with self.assertRaisesRegex(ReleaseReadinessError,'hash changed'):reader_artifact(self.wheel,'0'*64)
        with zipfile.ZipFile(self.wheel,'w') as z:z.writestr('data_loader.py','not a complete reader')
        with self.assertRaisesRegex(ReleaseReadinessError,'missing'):reader_artifact(self.wheel,sha(self.wheel))

    def test_stage_and_publication_preserve_existing_authority_and_inodes(self):
        self.stage();before=read_release_manifest(self.storage)
        self.assertEqual(self.report['verified_parts'],60)
        self.assertEqual(self.report['hashed_bytes'],self.plan['part_bytes'])
        result=self.promote();after=read_release_manifest(self.storage)
        self.assertEqual(after['datasets'][:-1],before['datasets']);self.assertEqual(after['datasets'][-1]['dataset_id'],DATASET_ID)
        for key in ['git','build','storage','environment_id','created_at']:self.assertEqual(after[key],before[key])
        self.assertEqual(sha(self.storage/'_primus_metadata/release_manifest.json'),self.plan['proposed_manifest_sha256'])
        self.assertEqual(result['new_parquet_payload_bytes'],0)
        for item in self.plan['part_links']:self.assertTrue((self.storage/item['target_relative']).samefile(self.source/item['source_relative']))

    def test_no_acceptance_no_publish_and_no_existing_dataset_overwrite(self):
        self.stage();self.report['installed_reader_verified']=False
        with self.assertRaisesRegex(ReleaseReadinessError,'acceptance'):self.promote()
        self.assertEqual(sha(self.storage/'_primus_metadata/release_manifest.json'),self.before)

    def test_same_size_corruption_is_rejected_by_full_hash(self):
        self.stage();p=self.shadow/self.plan['part_links'][0]['target_relative']
        with p.open('r+b') as f:f.seek(8);v=f.read(1);f.seek(8);f.write(bytes([v[0]^1]))
        with self.assertRaisesRegex(ReleaseReadinessError,'hash mismatch'):verify_stage(self.shadow,self.plan,guard=lambda:None)

    def test_schema_and_footer_cannot_be_trusted_from_hash_alone(self):
        self.setup_plan();stage_release(self.source,self.shadow,self.plan,self.wheel,guard=lambda:None)
        prefix=self.plan['entry']['canonical_components'][0];key=Path(self.plan['part_links'][0]['source_relative']).parts[1]
        self.plan['documents'][prefix+'/indexes/'+key+'.json']['rows']+=1
        with self.assertRaisesRegex(ReleaseReadinessError,'footer'):verify_stage(self.shadow,self.plan,guard=lambda:None)

    def test_schema_metadata_change_is_not_hidden_by_nested_list_normalization(self):
        import pyarrow.parquet as pq
        self.setup_plan();stage_release(self.source,self.shadow,self.plan,self.wheel,guard=lambda:None)
        item=self.plan['part_links'][0];p=self.shadow/item['target_relative']
        with pq.ParquetFile(p) as f:table=f.read()
        metadata=dict(table.schema.metadata);metadata[b'native_scale']=b'8'
        pq.write_table(table.replace_schema_metadata(metadata),p)
        item.update(bytes=p.stat().st_size,sha256=sha(p))
        with self.assertRaisesRegex(ReleaseReadinessError,'schema mismatch'):verify_stage(self.shadow,self.plan,guard=lambda:None)

    def test_column_name_change_is_not_accepted_as_compatible_schema(self):
        import pyarrow.parquet as pq
        self.setup_plan();stage_release(self.source,self.shadow,self.plan,self.wheel,guard=lambda:None)
        item=self.plan['part_links'][0];p=self.shadow/item['target_relative']
        with pq.ParquetFile(p) as f:table=f.read()
        names=list(table.column_names);names[2]='wrong_instrument';table=table.rename_columns(names)
        pq.write_table(table,p);item.update(bytes=p.stat().st_size,sha256=sha(p))
        with self.assertRaisesRegex(ReleaseReadinessError,'schema mismatch'):verify_stage(self.shadow,self.plan,guard=lambda:None)

    def test_payload_hash_read_cap_stops_before_publication(self):
        self.stage()
        with self.assertRaisesRegex(ReleaseReadinessError,'read budget'):verify_stage(self.shadow,self.plan,guard=lambda:None,hash_budget=1)

    def test_drifted_authority_is_preserved_never_rolled_back(self):
        self.stage();other=read_release_manifest(self.storage);other['updated_at']='2026-11-11T00:01:00Z';write_release_manifest(self.storage,other)
        changed=sha(self.storage/'_primus_metadata/release_manifest.json')
        with self.assertRaisesRegex(ReleaseReadinessError,'CAS drift'):self.promote()
        self.assertEqual(sha(self.storage/'_primus_metadata/release_manifest.json'),changed)

    def test_cas_recheck_after_actual_reader_probe_never_overwrites_concurrent_writer(self):
        self.stage()
        def drift(_):
            d=read_release_manifest(self.storage);d['updated_at']='2026-11-11T00:02:00Z';write_release_manifest(self.storage,d)
        with self.assertRaisesRegex(ReleaseReadinessError,'CAS drift'):self.promote(prerelease_reader_check=drift)
        self.assertNotIn(DATASET_ID,{x['dataset_id'] for x in read_release_manifest(self.storage)['datasets']})
        self.assertTrue((self.storage/self.plan['entry']['canonical_components'][0]).exists())

    def test_part_stat_change_after_acceptance_fails_closed(self):
        self.stage();p=self.shadow/self.plan['part_links'][0]['target_relative'];s=p.stat();os.utime(p,ns=(s.st_atime_ns,s.st_mtime_ns+1))
        with self.assertRaisesRegex(ReleaseReadinessError,'stat changed'):self.promote()

    def test_changed_source_evidence_and_staged_metadata_are_rejected(self):
        self.stage();p=self.source/'ledger.json';d=json.loads(p.read_text());d['unexpected']=True;atomic_json(p,d)
        with self.assertRaisesRegex(ReleaseReadinessError,'source evidence'):self.promote()

    def test_staged_public_metadata_or_wheel_cannot_be_replaced(self):
        self.stage();relative=next(iter(self.plan['documents']));(self.shadow/relative).write_text('{}')
        with self.assertRaisesRegex(ReleaseReadinessError,'metadata changed'):self.promote()

    def test_immutable_destination_and_shadow_refuse_reuse(self):
        self.stage()
        with self.assertRaisesRegex(ReleaseReadinessError,'shadow already exists'):
            stage_release(self.source,self.shadow,self.plan,self.wheel,guard=lambda:None)
        p=self.storage/self.plan['entry']['canonical_components'][0];p.mkdir(parents=True)
        with self.assertRaisesRegex(ReleaseReadinessError,'destination exists'):self.promote()

    def test_cross_device_link_error_has_no_copy_fallback(self):
        self.setup_plan()
        with patch('collectors.okx.derivative_publish.os.link',side_effect=OSError(errno.EXDEV,'cross-device')):
            with self.assertRaises(OSError):stage_release(self.source,self.shadow,self.plan,self.wheel,guard=lambda:None)
        self.assertFalse(list(self.shadow.rglob('*.parquet')))

    def test_missing_put_or_quote_acceptance_blocks_release(self):
        self.stage();self.report['public_reader_smokes'].pop()
        with self.assertRaises(ReleaseReadinessError):acceptance_ready(self.report,self.plan)

    def test_incomplete_run_flag_never_creates_runtime_output_or_starts_docker(self):
        from tools import release_okx_derivatives30 as runner
        d=json.loads((self.source/'ledger.json').read_text());d['status']='RUNNING';atomic_json(self.source/'ledger.json',d)
        output=io.StringIO();runtime=self.root/'must-not-exist'
        with patch.object(runner,'CANDIDATE',self.source),patch.object(runner,'ROOT',runtime),\
             patch.object(runner.subprocess,'run',side_effect=AssertionError('no Docker/subprocess while incomplete')),\
             contextlib.redirect_stdout(output):
            self.assertEqual(runner.main(['--run-approved']),2)
        self.assertFalse(runtime.exists());self.assertEqual(json.loads(output.getvalue())['runtime_writes'],0)

    def test_streamed_roundtrip_keeps_same_schema_readers_and_additive_CAS(self):
        artifact = self.setup_plan()
        self.plan = prepare_plan(self.source, self.previous, release_id='fixture-R',
            planned_at='2026-11-11T00:00:00Z', artifact=artifact, stream_documents=True)
        self.assertEqual(len(self.plan['documents']), 3)
        stage_release(self.source, self.shadow, self.plan, self.wheel, guard=lambda:None)
        report = verify_stage(self.shadow, self.plan, guard=lambda:None)
        report.update(status='R_INSTALLED_SHADOW_ACCEPTANCE_PASS', installed_reader_verified=True,
            legacy_tests_passed=True, skipped=0, public_reader_smokes=public_smokes(self.shadow, guard=lambda:None))
        self.report = report
        self.assertEqual(self.promote()['new_parquet_payload_bytes'], 0)

    def test_streamed_staged_day_is_hash_checked_before_footer_validation(self):
        artifact = self.setup_plan()
        self.plan = prepare_plan(self.source, self.previous, release_id='fixture-R',
            planned_at='2026-11-11T00:00:00Z', artifact=artifact, stream_documents=True)
        stage_release(self.source, self.shadow, self.plan, self.wheel, guard=lambda:None)
        relative = next(iter(self.plan['document_sources']))
        (self.shadow/relative).write_text('{}')
        with self.assertRaisesRegex(ReleaseReadinessError, 'hash changed'):
            verify_stage(self.shadow, self.plan, guard=lambda:None)


class FiniteRQueueTests(unittest.TestCase):
    def state(self,status='RUNNING',count=18,**changes):
        d=dict(status=status,completed={str(i):{} for i in range(count)},attempts=10);d.update(changes);return d

    def test_running_waits_and_unclean_exit_never_launches_R(self):
        from tools.wait_okx_derivatives30_release_20261111 import decision
        self.assertEqual(decision(self.state(),{},{},True),'WAIT_BATCH')
        self.assertEqual(decision(self.state(),{},{},False),'STOP_UNCLEAN_CONTROLLER_EXIT')

    def test_only_matching_clean_scheduled_lease_can_keep_waiting(self):
        from tools.wait_okx_derivatives30_release_20261111 import decision
        good=dict(attempt=10,error='CheckpointLeaseYield: CHECKPOINT_LEASE_YIELD')
        self.assertEqual(decision(self.state('STOPPED'),good,{},True),'WAIT_CLEAN_LEASE')
        self.assertEqual(decision(self.state('STOPPED'),dict(good,attempt=9),{},True),'WAIT_RECEIPT_FINALIZATION')
        self.assertTrue(decision(self.state('STOPPED'),dict(good,attempt=9),{},False).startswith('STOP_'))
        self.assertTrue(decision(self.state('STOPPED'),dict(good,error='OwnerPause'),{},True).startswith('STOP_'))

    def test_complete_needs60_acceptance_and_original_controller_exit(self):
        from tools.wait_okx_derivatives30_release_20261111 import decision
        candidate=dict(status='PRIVATE_NATIVE_ETH_DERIVATIVES30_PASS')
        receipt=dict(attempt=10,success=True)
        self.assertEqual(decision(self.state('COMPLETE',60),receipt,candidate,True),'WAIT_CONTROLLER_EXIT')
        self.assertEqual(decision(self.state('COMPLETE',60),receipt,candidate,False),'READY')
        self.assertTrue(decision(self.state('COMPLETE',60),{},candidate,False).startswith('STOP_'))
        self.assertTrue(decision(self.state('COMPLETE',59),{},candidate,False).startswith('STOP_'))
        self.assertTrue(decision(self.state('COMPLETE',60),{},{},False).startswith('STOP_'))

    def test_pin_change_is_not_refreshed_to_latest(self):
        from tools.wait_okx_derivatives30_release_20261111 import validate_pins
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'pin';p.write_text('old');config=dict(pins={str(p):sha(p)})
            validate_pins(config);p.write_text('new')
            with self.assertRaisesRegex(RuntimeError,'changed'):validate_pins(config)

    def test_worker_source_capsule_contains_tested_queue_but_not_checkout_reader(self):
        from tools import release_okx_derivatives30 as runner
        # Source ZIP is exercised from the extracted capsule too, not only
        # the developer's absolute /srv checkout. Production REPO stays fixed.
        with patch.object(runner, 'REPO', Path(__file__).resolve().parents[1]):
            body,pins=runner.sources()
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            self.assertEqual(set(z.namelist()),set(pins))
            self.assertIn('tools/wait_okx_derivatives30_release_20261111.py',pins)
            self.assertNotIn('data_loader.py',pins)
            self.assertFalse(any(n.startswith('loaders/') for n in pins))
            for name in z.namelist():self.assertEqual(hashlib.sha256(z.read(name)).hexdigest(),pins[name])


if __name__=='__main__':unittest.main()
