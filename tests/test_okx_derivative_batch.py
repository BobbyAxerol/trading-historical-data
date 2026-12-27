"""Synthetic transport/checkpoint tests; never production source evidence."""
import copy
from contextlib import redirect_stdout
import datetime as dt
import gzip
import io
import json
import os
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.derivative_batch import (AttemptLedger, MemberAudit, digest_json,
    normalize_day, select_inputs, verified_day, adopt_pilot, candidate_bundle)
from collectors.okx.numeric_archive import ArchiveError, MIB, atomic_json, encode_archive, sha

try:
    import pyarrow.parquet as pq
except ImportError:
    pq = None


class InventoryLedgerTests(unittest.TestCase):
    def inventory(self):
        start = dt.date(2026, 10, 5)
        return dict(files=[dict(product=p, day=(start+dt.timedelta(days=i)).isoformat(),
            inst_type=k, status='CAPTURED', consumer_released=False, replay_qualified=False,
            raw_bytes=10, raw_sha256='a'*64)
            for p, k in [('ETH-USD-futureschain', 'FUTURES'), ('ETH-USD-optionchain', 'OPTION')]
            for i in range(30)])

    def test_exact_inventory_and_duplicate_or_expansion_rejected(self):
        doc = self.inventory()
        self.assertEqual(len(select_inputs(doc)), 60)
        for mutate in (lambda d: d['files'].pop(),
                       lambda d: d['files'].append(copy.deepcopy(d['files'][0])),
                       lambda d: d['files'][0].update(day='2026-10-04'),
                       lambda d: d['files'][0].update(inst_type='SPOT'),
                       lambda d: d['files'][0].update(raw_sha256='z'*64)):
            bad = copy.deepcopy(doc); mutate(bad)
            with self.assertRaises(ArchiveError): select_inputs(bad)

    def test_explicit_other_products_not_expanded(self):
        doc = self.inventory(); doc['files'].append(dict(product='ETH-USDT'))
        self.assertEqual(len(select_inputs(doc)), 60)

    def packet(self):
        return dict(deadline_epoch=1000, limits=dict(cpu_seconds=100, expanded_bytes=1000, wall_seconds=1000))

    def test_cpu_expanded_deadline_and_packet_are_never_reset(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'ledger.json'; packet = self.packet()
            ledger = AttemptLedger(path, packet, now=lambda: 0)
            self.assertEqual(ledger.begin(), dict(cpu_seconds=100, expanded=0, wall_seconds=1000))
            ledger.finish(cpu_seconds=30.5, expanded_bytes=200, success=False)
            resumed = AttemptLedger(path, packet, now=lambda: 10)
            self.assertEqual(resumed.begin(), dict(cpu_seconds=69, expanded=200, wall_seconds=1000))
            resumed.finish(cpu_seconds=69.5, expanded_bytes=300, success=False)
            with self.assertRaises(ArchiveError): AttemptLedger(path, packet, now=lambda: 10).begin()
            changed = dict(packet, deadline_epoch=2000)
            with self.assertRaises(ArchiveError): AttemptLedger(path, changed, now=lambda: 10)

    def test_unclean_oom_running_marker_blocks_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'ledger.json'; packet = self.packet()
            AttemptLedger(path, packet, now=lambda: 0).begin()
            with self.assertRaisesRegex(ArchiveError, 'unclean'):
                AttemptLedger(path, packet, now=lambda: 0)

    def test_absolute_expiry_and_invalid_accounting(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'ledger.json'; packet = self.packet()
            with self.assertRaises(ArchiveError): AttemptLedger(path, packet, now=lambda: 1000).begin()
            ledger = AttemptLedger(path, packet, now=lambda: 0); ledger.begin()
            for cpu, expanded in ((float('nan'), 1), (-1, 1), (1, -1)):
                with self.assertRaises(ArchiveError):
                    ledger.finish(cpu_seconds=cpu, expanded_bytes=expanded, success=False)

    def test_wall_and_completed_status_do_not_reset(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'ledger.json';packet=self.packet()
            ledger=AttemptLedger(path,packet,now=lambda:0);ledger.begin()
            ledger.finish(cpu_seconds=1,expanded_bytes=2,success=False,wall_seconds=1000)
            with self.assertRaises(ArchiveError):AttemptLedger(path,packet,now=lambda:0).begin()
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'ledger.json';ledger=AttemptLedger(path,packet,now=lambda:0);ledger.begin()
            ledger.finish(cpu_seconds=1,expanded_bytes=2,success=True)
            with self.assertRaises(ArchiveError):AttemptLedger(path,packet,now=lambda:0).begin()


class RunnerPlanTests(unittest.TestCase):
    def test_source_package_is_deterministic_and_hash_changes_with_code(self):
        import tools.run_okx_derivatives30 as runner
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            names=['requirements-reader.lock','requirements-build.lock','storage_manifest.py',
                   'tools/run_okx_derivatives30.py','configs/okx_derivatives30.packet.json',
                   'collectors/okx/batch.py','loaders/reader.py']
            for name in names:
                path=root/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_text('fixture\n')
            with patch.object(runner,'REPO',root):
                first=runner.source_package();self.assertEqual(first,runner.source_package())
                (root/'loaders/reader.py').write_text('changed\n')
                self.assertNotEqual(first,runner.source_package())

    def test_old_generic_approval_cannot_start_new_runtime(self):
        import tools.run_okx_derivatives30 as runner
        packet=dict(branch='feat/option-ingestion');binding=digest_json(packet)
        with patch.object(runner,'plan',return_value=(packet,b'')),patch('os.getuid',return_value=1000),\
                patch.object(Path,'cwd',return_value=runner.REPO),\
                patch('sys.argv',['runner','--run','--expected-plan-sha256',binding]),\
                patch.dict(os.environ,{'PRIMUS_HMD_OKX_H05_H10_APPROVED':'approved'},clear=True):
            with self.assertRaisesRegex(SystemExit,'exact owner-reviewed'):runner.main()

    def test_read_only_plan_and_bootstrap_syntax(self):
        import tools.run_okx_derivatives30 as runner
        packet=dict(status='PROPOSED_NOT_OWNER_APPROVED');out=io.StringIO()
        with patch.object(runner,'plan',return_value=(packet,b'')),\
                patch('sys.argv',['runner','--plan']),redirect_stdout(out):runner.main()
        self.assertEqual(json.loads(out.getvalue())['plan_sha256'],digest_json(packet))
        compile(runner.BOOTSTRAP,'reviewed_bootstrap','exec')


@unittest.skipUnless(pq, 'matching pinned reader dependencies required')
class NativeBatchTests(unittest.TestCase):
    def source(self, root, *, crossed=False, missing_bootstrap=False, members=2,
               day='2026-11-01', kind='OPTION'):
        raw = root/'raw.tar.gz'
        names = (['ETH-USD-261127-2000-C', 'ETH-USD-261127-2100-P'][:members]
                 if kind=='OPTION' else ['ETH-USD-261127'])
        stamp=int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
        with tarfile.open(raw, 'w:gz') as archive:
            for name in names:
                rows = []
                for i in range(12):
                    action = 'snapshot' if i in (0, 6) and not missing_bootstrap else 'update'
                    rows.append(json.dumps(dict(instId=name, action=action, ts=str(stamp+i//2),
                        bids=[['0.1', '1', '1']], asks=[['0.09' if crossed else '0.2', '2', '2']])).encode()+b'\n')
                body = b''.join(rows)
                member = tarfile.TarInfo(name+'-L2orderbook-400lv-'+day+'.data'); member.size=len(body)
                archive.addfile(member, io.BytesIO(body))
        item = dict(product='ETH-USD-optionchain' if kind=='OPTION' else 'ETH-USD-futureschain', inst_type=kind, day=day,
                    raw_path=str(raw), raw_sha256=sha(raw), raw_bytes=raw.stat().st_size)
        return raw, item

    def test_whole_crc_native_proof_and_exact_reuse(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); raw,item=self.source(root); out=root/'day'
            day=normalize_day(raw,item,out,dict(expanded=0,expanded_cap=MIB),lambda:None)
            self.assertEqual(day['rows'],24); self.assertFalse(day['consumer_released'])
            self.assertEqual(day['profile']['native_quantity_unit'],'CONTRACTS')
            self.assertEqual(len(day['members']),2)
            self.assertTrue(all(x['reference_prefix_rows']==12 for x in day['members'].values()))
            self.assertEqual(verified_day(out,item,sha(out/'result.json'),sha(out/'qualified.json')),day)
            (out/'i64-zstd6.parquet').write_bytes(b'changed')
            with self.assertRaises(ArchiveError):
                verified_day(out,item,sha(out/'result.json'),sha(out/'qualified.json'))

    def test_rejected_book_keeps_transport_but_no_qualified_receipt(self):
        for flags in (dict(crossed=True), dict(missing_bootstrap=True)):
            with tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp); raw,item=self.source(root,**flags); out=root/'day'
                with self.assertRaises(ArchiveError):
                    normalize_day(raw,item,out,dict(expanded=0,expanded_cap=MIB),lambda:None)
                self.assertTrue(raw.exists());self.assertTrue((out/'result.json').exists())
                self.assertTrue((out/'rejected.json').exists()); self.assertFalse((out/'qualified.json').exists())

    def test_group_split_preserves_physical_cursors_and_callback_indexes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); raw,item=self.source(root); seen=[]; out=root/'day'
            result=encode_archive(raw,item,out,dict(expanded=0,expanded_cap=MIB),lambda:None,
                variants=(('i64',6),),max_group_bytes=600,
                on_group=lambda rows,group:seen.append((group,[r[:2] for r in rows])))
            meta=result['variants']['i64-zstd6'];self.assertGreater(len(meta['row_groups']),1)
            self.assertTrue(all(g['arrow_bytes']<=600 for g in meta['row_groups']))
            self.assertEqual([g for g,_ in seen],list(range(len(seen))))
            self.assertEqual([r for _,rows in seen for r in rows],[(o,i) for o in range(2) for i in range(12)])

    def test_truncated_source_never_commits_qualification(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);raw,item=self.source(root);raw.write_bytes(raw.read_bytes()[:-8])
            item.update(raw_sha256=sha(raw),raw_bytes=raw.stat().st_size)
            with self.assertRaises((OSError,EOFError)):
                normalize_day(raw,item,root/'day',dict(expanded=0,expanded_cap=MIB),lambda:None)
            self.assertFalse((root/'day/qualified.json').exists())

    def test_invalid_callback_variant_cannot_audit_a_different_encoding(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);raw,item=self.source(root)
            with self.assertRaises(ArchiveError):
                encode_archive(raw,item,root/'day',dict(expanded=0,expanded_cap=MIB),lambda:None,
                               variants=(('decimal',3),),on_group=lambda *_:None)

    def test_qualified_pilot_adoption_uses_same_inode_without_reencoding(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);raw,item=self.source(root);prior=root/'pilot'
            normalize_day(raw,item,prior,dict(expanded=0,expanded_cap=MIB),lambda:None)
            key='ETH-USD-optionchain-2026-11-01';batch=root/'batch'
            (batch/'adopted').mkdir(parents=True);(batch/'days').mkdir()
            os.link(prior/'i64-zstd6.parquet',batch/'adopted'/(key+'.parquet'))
            spec=dict(key=key,receipt_relative='pilot/result.json',receipt_sha256=sha(prior/'result.json'),
                qualification_relative='pilot/qualified.json',qualification_sha256=sha(prior/'qualified.json'))
            day=adopt_pilot(batch/'days'/key,item,spec,root)
            self.assertEqual(day['rows'],24)
            self.assertEqual((batch/'days'/key/'i64-zstd6.parquet').stat().st_ino,
                             (prior/'i64-zstd6.parquet').stat().st_ino)

    def test_synthetic_60_day_files_candidate_is_readable_without_shared_promotion(self):
        from tests.test_storage_manifest import manifest
        from collectors.okx.derivative_qualification import public_smokes
        from loaders.okx_derivative_books import resolve_bundle
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);inputs=[];completed={};batch=root/'batch';(batch/'days').mkdir(parents=True)
            budget=dict(expanded=0,expanded_cap=16*MIB)
            for index in range(30):
                day=(dt.date(2026,10,5)+dt.timedelta(days=index)).isoformat()
                for kind in ('OPTION','FUTURES'):
                    raw_root=root/(day+kind);raw_root.mkdir();raw,item=self.source(raw_root,day=day,kind=kind)
                    key=item['product']+'-'+day;directory=batch/'days'/key
                    normalize_day(raw,item,directory,budget,lambda:None);inputs.append(item)
                    completed[key]=dict(receipt_sha256=sha(directory/'result.json'),
                                        qualification_sha256=sha(directory/'qualified.json'))
            with patch('storage_manifest.read_release_manifest',return_value=manifest(contracts=['hmd-loader-v1','hmd-okx-books-v1'])):
                summary=candidate_bundle(batch,dict(inputs=inputs,inventory_sha256='a'*64),completed)
            self.assertEqual((summary['files'],summary['instruments'],summary['member_days']),(60,3,90))
            bundle,_=resolve_bundle(batch)
            self.assertIn('PRIVATE_OPERATOR',bundle['acceptance_context'])
            self.assertEqual(len(public_smokes(batch,guard=lambda:None)),3)


if __name__=='__main__': unittest.main()
