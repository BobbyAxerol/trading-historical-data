"""Stdlib-only PRIVATE pipeline fences; never build a wheel or read market data."""
import ast
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from tools.okx_overnight import n03_package as n
from tests.test_storage_manifest import manifest
from storage_manifest import StorageCompatibilityError


class N03PackageTests(unittest.TestCase):
    def test_released_reader_version_cannot_be_reused_even_if_only_filename_declares_it(self):
        previous=manifest();entry=previous['datasets'][0]
        for metadata in ({'reader_version':'0.1.0rc10'},
            {'reader_artifact_reference':{'version':'0.1.0rc10'}},
            {'reader_artifact_reference':{'path':'public/primus_historical_market_data-0.1.0rc10-py3-none-any.whl'}}):
            previous['datasets'][0]=dict(entry,**metadata)
            with self.subTest(metadata=metadata):
                with self.assertRaisesRegex(QualificationError,'NEW_UNIQUE_READER_VERSION'):
                    n.new_reader_version(previous,'0.1.0rc10')
                n.new_reader_version(previous,'0.1.0rc11')

    def test_draft_manifest_or_unversioned_reader_blocks_preparation(self):
        with self.assertRaises(StorageCompatibilityError):n.new_reader_version(manifest(status='draft'),'0.1.0rc11')
        for value in ('latest','0.1.0',True):
            with self.assertRaises(QualificationError):n.new_reader_version(manifest(),value)

    def test_pinned_bytes_exact_hash_type_size_and_read_debit(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'fixture';path.write_bytes(b'synthetic bytes');charged=[]
            pin=hashlib.sha256(path.read_bytes()).hexdigest()
            self.assertEqual(n.pinned(path,pin,maximum=32,guard=lambda:None,charge=charged.append),b'synthetic bytes')
            self.assertEqual(charged,[15])
            for digest,maximum in [('0'*64,32),(pin,1)]:
                with self.assertRaises(QualificationError):n.pinned(path,digest,maximum=maximum,guard=lambda:None,charge=charged.append)
            link=Path(folder)/'link';link.symlink_to(path)
            with self.assertRaises(QualificationError):n.pinned(link,pin,maximum=32,guard=lambda:None,charge=charged.append)

    def test_write_new_never_overwrites_or_uses_symlinked_parent(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'nested/fixture.json';n.write_new(path,b'{}')
            with self.assertRaises(QualificationError):n.write_new(path,b'changed')
            self.assertEqual(path.read_bytes(),b'{}')
            (root/'alias').symlink_to(root/'nested')
            with self.assertRaises(QualificationError):n.write_new(root/'alias/new.json',b'{}')
            with self.assertRaises(QualificationError):n.write_new(root/'too-large',b'x'*(4*n.MIB+1))

    def test_owned_tiny_stdlib_child_is_charged_before_start_without_environment_install(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);log=root/'child.log';charges=[]
            def charge(value):self.assertFalse(log.exists());charges.append(value)
            receipt=n.child([sys.executable,'-I','-B','-c','print("fixture-only")'],log,cwd=root,tmp=root,
                guard=lambda:None,charge=charge,timeout=5,read_reserve=4*n.MIB)
            self.assertEqual(log.read_text().strip(),'fixture-only');self.assertEqual(charges,[4*n.MIB])
            self.assertEqual(receipt['charged_read_bytes'],4*n.MIB)
            self.assertEqual(receipt['read_basis'],'CONSERVATIVE_CHILD_RESERVATION_NOT_MEASURED_TOTAL')
            self.assertFalse(receipt['terminal_rchar_complete'])
            self.assertGreaterEqual(receipt['child_cpu_seconds'],0)

    def test_owned_child_failure_and_guard_failure_retain_evidence_without_retry(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);log=root/'failed.log';charges=[]
            with self.assertRaisesRegex(QualificationError,'CHILD_FAILED_RETAIN_LOG'):
                n.child([sys.executable,'-I','-B','-c','print("retained");raise SystemExit(3)'],log,cwd=root,tmp=root,
                    guard=lambda:None,charge=charges.append,timeout=5,read_reserve=4*n.MIB)
            self.assertEqual(log.read_text().strip(),'retained');self.assertEqual(charges,[4*n.MIB])
            def denied():raise ValueError('finite phase guard')
            with self.assertRaisesRegex(ValueError,'finite phase guard'):
                n.child([sys.executable,'-I','-B','-c','print("MUST NOT START")'],root/'blocked.log',cwd=root,tmp=root,
                    guard=denied,charge=charges.append,timeout=5,read_reserve=65536)
            self.assertFalse((root/'blocked.log').exists());self.assertEqual(charges,[4*n.MIB])

    def test_child_cannot_renew_limits_or_replace_existing_log(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);log=root/'old.log';log.write_bytes(b'evidence');charges=[]
            for options in (dict(timeout=241,read_reserve=1),dict(timeout=1,read_reserve=4*1024**3+1),
                dict(timeout=1,read_reserve=1)):
                with self.assertRaises(QualificationError):
                    n.child(['not-executed'],log,cwd=root,tmp=root,guard=lambda:None,charge=charges.append,**options)
            self.assertEqual(log.read_bytes(),b'evidence')

    def index(self,root):
        path=root/'index.sqlite'
        with sqlite3.connect(path) as db:
            db.execute('CREATE TABLE series(kind,instrument,bar,rows,first_ms,last_ms)')
            rows=[('trades',instrument,'',100,1000,100000000) for instrument in
                ('BETH-ETH','ETH-USDT','ETH-USDT-SWAP','ETH-USD-SWAP','ETH-USD-261225','ETH-USD-261225-3000-C')]
            rows += [('bars','BETH-ETH','1m',43201,1000,100000000),('mark','ETH-USD-SWAP','1m',43201,1000,100000000)]
            db.executemany('INSERT INTO series VALUES(?,?,?,?,?,?)',rows)
        return path

    def test_cases_cover_six_native_trade_groups_bar_and_mark_without_chain_materialization(self):
        with tempfile.TemporaryDirectory() as folder:
            index=self.index(Path(folder));charges=[]
            cases=n.probe_cases(index,guard=lambda:None,charge=charges.append)
            self.assertEqual(len(cases),8);self.assertEqual(len([c for c in cases if c['kind']=='trades']),6)
            self.assertTrue(all(0<c['end_ms']-c['start_ms']<=86400000 for c in cases))
            self.assertEqual(cases[4]['instrument'],'ETH-USD-261225')
            self.assertEqual(cases[5]['instrument'],'ETH-USD-261225-3000-C')
            self.assertEqual(cases[-1]['coverage_rows'],43201);self.assertEqual(charges,[index.stat().st_size])

    def test_missing_native_group_or_bad_native_bar_is_not_partial_pass(self):
        for variation in ('missing','bar'):
            with self.subTest(variation=variation),tempfile.TemporaryDirectory() as folder:
                index=self.index(Path(folder))
                with sqlite3.connect(index) as db:
                    if variation=='missing':db.execute("DELETE FROM series WHERE instrument='ETH-USD-261225-3000-C'")
                    else:db.execute("UPDATE series SET bar='5m' WHERE kind='mark'")
                with self.assertRaises(QualificationError):n.probe_cases(index,guard=lambda:None,charge=lambda size:None)

    def test_fresh_installed_and_shadow_programs_compile_and_bind_artifact_origins(self):
        code=n.installed_program('/private/installed','/frozen/source');ast.parse(code)
        self.assertIn("'/private/installed/'",code);self.assertIn('r.testsRun>=100',code)
        self.assertIn('not r.skipped',code);self.assertNotIn('pip install',code)
        smoke=n.shadow_program('/private/installed','/frozen/source','/private/shadow','a'*64,[])
        ast.parse(smoke);self.assertIn('page_values',smoke);self.assertIn('max_rows=16',smoke)
        self.assertIn('not set(keys)&set(following)',smoke);self.assertNotIn('assert_loader_compatible =',smoke)

    def test_child_result_parses_only_bounded_final_json_and_accounts_bytes(self):
        with tempfile.TemporaryDirectory() as folder:
            log=Path(folder)/'result';log.write_bytes(b'fixture log\n{"status":"fixture"}\n');charges=[]
            self.assertEqual(n.last_json(log,guard=lambda:None,charge=charges.append),{'status':'fixture'})
            self.assertEqual(charges,[log.stat().st_size])
            log.write_bytes(b'x'*(2*n.MIB+1))
            with self.assertRaises(QualificationError):n.last_json(log,guard=lambda:None,charge=charges.append)

    def test_live_or_unsettled_a1_stops_before_any_build_install_or_shadow_write(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for name in ('run','a1','storage','source','wheelhouse'): (root/name).mkdir()
            candidate=root/'a1/a1/shadow'/n.PREFIX/'candidate.json';candidate.parent.mkdir(parents=True);candidate.write_bytes(b'{}')
            pin=hashlib.sha256(b'{}').hexdigest();run=root/'run'
            for name in ('n02-a1-result.json','n02-a1-registration.json'): (run/name).write_bytes(b'{}')
            completion=dict(status='RUNNING_PRIVATE_A1',candidate_relative='a1/shadow/'+n.PREFIX+'/candidate.json',candidate_sha256=pin)
            raw=encoded(completion);(run/'n02-completion.json').write_bytes(raw)
            reg=dict(phase='N03',attempt='a1',network_requests=0,raw_deleted=0,consumer_released=False,
                n02=dict(attempt='a1',completion_sha256=hashlib.sha256(raw).hexdigest(),result_sha256=pin,
                    registration_sha256=pin,candidate_sha256=pin))
            with self.assertRaisesRegex(QualificationError,'N03_SETTLED_A1_HASH_CHAIN_REQUIRED'):
                n.prepare(reg,run=run,a1=root/'a1',storage=root/'storage',source=root/'source',
                    work=root/'work',wheelhouse=root/'wheelhouse',guard=lambda:None,charge=lambda size:None)
            self.assertFalse((root/'work').exists());self.assertEqual(list((root/'source').iterdir()),[])


if __name__=='__main__':unittest.main()
