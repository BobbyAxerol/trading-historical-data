"""Generated OLD/current-pin regressions, not runtime qualification or release."""
from copy import deepcopy
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock,patch

from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f4_origin_bridge as b,f4_production18_bounds as bounds,f4r_authority as r


class OriginBridgeTests(unittest.TestCase):
    def setUp(self):
        self.old=dict(schema=b.OLD_SCHEMA,manifest_sha256=r.OLD_MANIFEST,
            metadata_sha256={'old_shadow_report':'b'*64,'old_inventory_rows':'c'*64},
            nodes=[['crypto/okx/example/part.parquet',1,2,3,4]],
            payload_bytes_read=0,unrelated_store_scanned=False)
        self.proof=dict(old_pin=r.OLD_MANIFEST,read_pin=r.MANIFEST,bridge_sha256='a'*64,
            authority_sha256='d'*64,old_origin_sha256=b.sha(encoded(self.old)))

    def test_distinct_real_pins_preserve_exact_original_evidence(self):
        original=encoded(self.old);wrapped=b.wrap(self.old,self.proof)
        self.assertNotEqual(r.OLD_MANIFEST,r.MANIFEST)
        self.assertEqual(wrapped['manifest_sha256'],r.MANIFEST)
        self.assertEqual(wrapped['old_origin']['manifest_sha256'],r.OLD_MANIFEST)
        self.assertEqual(encoded(b.unwrap(wrapped,self.proof)),original)

    def test_old_receipt_cannot_be_relabelled_as_current(self):
        for key,value in (('manifest_sha256',r.MANIFEST),('payload_bytes_read',1),
                ('unrelated_store_scanned',True),('schema',b.SCHEMA)):
            old=deepcopy(self.old);old[key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):b.wrap(old,self.proof)

    def test_every_wrapper_identity_and_unexpected_field_is_checked(self):
        for key in ('schema','manifest_sha256','approved_old_manifest_sha256',
                'manifest_bridge_sha256','bridge_authority_sha256','old_origin_sha256','extra'):
            body=b.wrap(self.old,self.proof);body[key]='wrong'
            with self.subTest(key=key),self.assertRaises(ValueError):b.unwrap(body,self.proof)

    def test_physical_old_identity_changes_are_not_exempt_new_inodes(self):
        body=deepcopy(b.wrap(self.old,self.proof));body['old_origin']['nodes'][0][2]=999
        with self.assertRaises(ValueError):b.unwrap(body,self.proof)

    def test_actual_runtime_route_applies_bridge_before_old_manifest_join(self):
        old=deepcopy(self.old)
        with patch.object(b,'runtime_proof',return_value=self.proof) as proof,\
                patch.object(bounds,'_canonical_seen_original',return_value=old) as original:
            result=bounds.canonical_seen(Path('/generated/storage'),r.MANIFEST,guard=lambda:None,charge=lambda *v:None)
        self.assertEqual(original.call_args.args[1],r.OLD_MANIFEST)
        self.assertTrue(proof.call_args.kwargs['verify_current'])
        self.assertEqual(b.unwrap(result,self.proof),self.old)

    def test_old_single_pin_route_remains_unchanged(self):
        with patch.object(b,'runtime_proof') as proof,\
                patch.object(bounds,'_canonical_seen_original',return_value=self.old) as original:
            self.assertEqual(bounds.canonical_seen(Path('/generated/storage'),r.OLD_MANIFEST,
                guard=lambda:None,charge=lambda *v:None),self.old)
        proof.assert_not_called();self.assertEqual(original.call_args.args[1],r.OLD_MANIFEST)

    def test_reuse_validates_bridge_without_following_mutable_current_manifest(self):
        from tests.test_okx_f4_production18_bounds import InitialOriginTests
        with tempfile.TemporaryDirectory() as folder:
            root,shadow,path,old,inventory,payload=InitialOriginTests().fixture(folder)
            nodes=bounds._inventory_origins(root,inventory,shadow,payload,
                guard=lambda:None,charge=lambda *v:None)
            origin=dict(self.old,nodes=nodes)
            facts=dict(self.proof,old_origin_sha256=b.sha(encoded(origin)))
            wrapped=b.wrap(origin,facts)
            with patch.object(b,'runtime_proof',return_value=facts) as proof:
                self.assertEqual(bounds.origin_inodes(wrapped,root,r.MANIFEST,
                    guard=lambda:None),{(path.stat().st_dev,path.stat().st_ino)})
                proof.assert_called_once()
                self.assertFalse(proof.call_args.kwargs['verify_current'])
                path.unlink();path.write_bytes(b'different inode/size')
                with self.assertRaises(ValueError):bounds.origin_inodes(wrapped,root,r.MANIFEST,
                    guard=lambda:None)

    def test_actual_register_path_reads_inner_old_nodes_before_native_freeze(self):
        from tools.okx_overnight import f4_production18_runtime as runtime
        from tests.test_okx_f4_production18_bounds import InitialOriginTests
        with tempfile.TemporaryDirectory() as folder:
            root,shadow,path,old,inventory,payload=InitialOriginTests().fixture(folder)
            nodes=bounds._inventory_origins(root,inventory,shadow,payload,
                guard=lambda:None,charge=lambda *v:None)
            origin=dict(self.old,nodes=nodes)
            facts=dict(self.proof,old_origin_sha256=b.sha(encoded(origin)))
            stage=Path(folder)/'stage';stage.mkdir()
            receipt=Path(folder)/'origin.json'
            meter=Mock();ledger=Mock()
            ledger.reserve.return_value={'deadline_ms':int(runtime.DEADLINE*1000)-60000,'token':'a'*64}
            config=dict(manifest_sha256=r.MANIFEST,source_zip_sha256='b'*64,
                activation_binding='c'*64,scope_sha256='d'*64,per_cycle_work_limits={})
            with patch.object(runtime,'STAGE',stage),patch.object(runtime,'ORIGIN',receipt),\
                    patch.object(runtime,'STORAGE',root),\
                    patch.object(runtime,'precreate_shape',return_value=['GENERATED_SHAPE_ONLY']),\
                    patch.object(runtime.dual,'CommissionLedger',return_value=ledger),\
                    patch.object(b,'runtime_proof',return_value=facts),\
                    patch.object(bounds,'_canonical_seen_original',return_value=origin),\
                    patch.object(runtime.cycle,'freeze',side_effect=RuntimeError('FIXTURE_AFTER_ORIGIN')) as freeze:
                with self.assertRaisesRegex(RuntimeError,'FIXTURE_AFTER_ORIGIN'):
                    runtime.register_cycle('canary',config,object(),object(),meter)
            meter.install_origin.assert_called_once_with({(path.stat().st_dev,path.stat().st_ino)})
            self.assertEqual(b.unwrap(json.loads(receipt.read_bytes()),facts),origin)
            freeze.assert_called_once()
            self.assertEqual(list((stage/'canary/wire').iterdir()),[])

    def bridge(self):
        return dict(schema='HMD_F4R_TRANSITIVE_MANIFEST_BRIDGE_V1',predecessor_sha256='a'*64,
            retained_de00_to_1e1_reconciliation_sha256='b'*64,approved_old_pin=r.OLD_MANIFEST,
            approved_read_pin=r.MANIFEST,changed_paths=[['updated_at']],six_entries_sha256='c'*64,
            old_1e1_bytes_recovered=False,
            limitation='TRANSITIVE_RETAINED_PROOF_NOT_INVENTED_EXACT_1E1_BYTE_DIFF')

    def check(self,value,**overrides):
        raw=encoded(value);args=dict(expected_sha256=b.sha(raw),old_pin=r.OLD_MANIFEST,read_pin=r.MANIFEST)
        args.update(overrides);return b.checked_bridge(raw,**args)

    def test_pinned_transitive_bridge_is_not_an_exact_old_byte_diff(self):
        self.assertFalse(self.check(self.bridge())['old_1e1_bytes_recovered'])

    def test_modified_or_missing_bridge_proof_is_refused(self):
        value=self.bridge()
        for key,replacement in (('approved_old_pin',r.MANIFEST),('approved_read_pin','f'*64),
                ('old_1e1_bytes_recovered',True),('limitation','EXACT_OLD_BYTES_RECOVERED'),
                ('schema','other'),('extra',True)):
            body=dict(value);body[key]=replacement
            with self.subTest(key=key),self.assertRaises(ValueError):self.check(body)
        with self.assertRaises(ValueError):self.check(value,expected_sha256='0'*64)
        with self.assertRaises(ValueError):self.check(value,old_pin=r.MANIFEST)

    def test_runtime_loader_checks_current_manifest_and_all_six_entries(self):
        from tools.okx_overnight import f4_production18 as packet
        from tools.okx_overnight.f_finish_f4_ongoing import ELIGIBLE
        from tools.okx_overnight.authority import exclusive_bytes
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);storage=root/'storage';meta=storage/'_primus_metadata';meta.mkdir(parents=True)
            entries={name:dict(dataset_id=name) for name in sorted(ELIGIBLE)}
            current=encoded(dict(datasets=list(entries.values())))
            approved=b.sha(current);value=self.bridge()
            value.update(approved_read_pin=approved,six_entries_sha256=b.sha(encoded(entries)))
            raw=encoded(value);exclusive_bytes(root/'manifest-bridge.json',raw)
            exclusive_bytes(meta/'release_manifest.json',current)
            reg=root/'f4-stage-1/canary';reg.mkdir(parents=True)
            original=encoded(dict(manifest_sha256=r.OLD_MANIFEST,
                canonical_origin_sha256=self.proof['old_origin_sha256']))
            exclusive_bytes(reg/'registration.json',original)
            sqlite3.connect(root/'budget.sqlite').close()
            authority=dict(manifest_bridge_sha256=b.sha(raw));charged=[]
            with patch.object(packet,'CONTEXT',{'generated':True}),patch.object(packet,'ROOT',root),\
                    patch.object(packet.activation,'RUN',root),patch.object(r,'MANIFEST',approved),\
                    patch.object(r,'OLD_REGISTRATION',b.sha(original)),\
                    patch.object(r,'authority',return_value=(authority,'d'*64)):
                proof=b.runtime_proof(storage,approved,guard=lambda:None,
                    charge=lambda *v:charged.append(v),verify_current=True)
                self.assertEqual(proof['read_pin'],approved)
                self.assertEqual(proof['old_pin'],r.OLD_MANIFEST)
                self.assertEqual(sum(v[1] for v in charged),len(raw)+len(original)+len(current))
                # External current changes block initial capture, never repin.
                (meta/'release_manifest.json').unlink()
                exclusive_bytes(meta/'release_manifest.json',b'{"datasets":[]}')
                with self.assertRaises(ValueError):b.runtime_proof(storage,approved,
                    guard=lambda:None,verify_current=True)
                with self.assertRaises(ValueError):b.runtime_proof(storage,'f'*64,
                    guard=lambda:None,verify_current=True)
                # Reuse binds the approved anchor; a caller independently
                # checks its own CAS successor. No mutable manifest is read.
                self.assertEqual(b.runtime_proof(storage,approved,guard=lambda:None,
                    verify_current=False),proof)
                (root/'manifest-bridge.json').unlink()
                exclusive_bytes(root/'manifest-bridge.json',raw+b' ')
                with self.assertRaises(ValueError):b.runtime_proof(storage,approved,
                    guard=lambda:None,verify_current=False)


if __name__=='__main__':unittest.main()
