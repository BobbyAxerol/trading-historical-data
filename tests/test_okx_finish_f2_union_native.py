"""Actual codec/SDK on GENERATED snapshots; ordinary heavy slot required.

No skip/fallback. Not evidence for original-source acceptance or real users.
"""
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
import sqlite3
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_canonical_batches import MinuteBatches
from collectors.okx.venue_canonical_candidate import Candidate,initialize
from collectors.okx.venue_canonical_writer import write_batch,write_canonical_rows
from collectors.okx.venue_page_acceptance import request_binding
from loaders.okx_venue import OHLCV_ID,CryptoOKX1m,expected_schema
from storage_manifest import read_release_manifest,write_release_manifest
from tests.test_okx_venue_canonical_batches import complete_chain,add,result
from tests.test_okx_venue_canonical_writer import fixture
from tests.test_okx_venue_reader import digest
from tools.okx_overnight.night_n2_release_data import create_index,bar_projection
from tools.okx_overnight.f_finish_f2_union import assemble,PREFIX

M=60000


class F2UnionNativeTests(unittest.TestCase):
    def make(self,*,revision=False):
        from tests.test_okx_venue_reader import VenueReaderTests
        fixture_case=VenueReaderTests();fixture_case.setUp();self.addCleanup(fixture_case.doCleanups)
        root=fixture_case.root;payload=root/'candidate-payload';payload.mkdir()
        parts=complete_chain();request=parts[0][3];binding=request_binding(request)[0]
        (payload/binding).mkdir();candidate=create_index(root/'candidate.sqlite');initialize(candidate)
        self.addCleanup(candidate.close)
        sink=Candidate(candidate,prefix=PREFIX,
            write=lambda batch,bound:write_batch(payload,batch,bound,guard=lambda:None,charge=lambda *args:None),
            guard=lambda:None)
        sink.begin(request);batches=MinuteBatches(request,emit=sink.add,max_rows=2)
        for part in parts:add(batches,part)
        window=result(parts);sink.close(window,batches.finish(window))
        _,native=fixture();fresh=sorted([bar_projection(row) for batch in native for row in batch['rows']],
            key=lambda row:row['time'])
        old=[deepcopy(row) for row in fresh]
        for row in old:row.update(source='synthetic_old_other_capture',source_sha256='c'*64,
            ingested_at=row['ingested_at']+M)
        tail=deepcopy(old[-1]);tail.update(time=tail['time']+M,known_from_ms=tail['known_from_ms']+M,
            ingested_at=tail['ingested_at']+M);old.append(tail)
        sol=deepcopy(old[0]);sol.update(symbol='SOL-USDT-SWAP',base_currency='SOL',volume_unit='SOL')
        if revision:old[0]['close']+=Decimal('0.000000000000000001')
        fixture_case.publish([[old],[[sol]]])
        ref=read_release_manifest(root)['datasets'][0]['release_index_reference']
        return root,payload,candidate,ref,fresh,old

    def test_whole_candidate_keeps_old_sol_tail_and_uses_only_public_tables(self):
        root,payload,candidate,ref,fresh,old=self.make();shadow=root/'union-shadow';charges=[]
        report=assemble(root,ref,payload,candidate,shadow,root/'overlap.jsonl',
            guard=lambda:None,charge=lambda kind,n:charges.append((kind,n)))
        self.assertFalse(report['consumer_released']);self.assertTrue(report['old_public_overlap_checked'])
        self.assertEqual(report['old_products_preserved'],2)
        with sqlite3.connect(shadow/report['index']['path']) as db:
            self.assertEqual(db.execute('SELECT instrument,rows FROM series ORDER BY instrument').fetchall(),
                [('ETH-USDT-SWAP',6),('SOL-USDT-SWAP',1)])
            self.assertEqual({row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")},
                {'series','parts','coverage','universe'})
            new_path=db.execute('SELECT path FROM parts WHERE path NOT LIKE ? LIMIT 1',('%retained-%',)).fetchone()[0]
            self.assertEqual((shadow/new_path).stat().st_ino,payload.joinpath(*Path(new_path).parts[-2:]).stat().st_ino)
        # Install accepted-looking GENERATED metadata solely for an actual SDK
        # page/coverage fixture. It is not a production manifest promotion.
        import json
        release=dict(contract='hmd-okx-venue-consumer-v1',dataset_id=OHLCV_ID,
            status='ACCEPTED_PUBLIC_VENUE_SNAPSHOT',source_proof_verified=True,consumer_released=True,
            amount_scale=24,index=report['index'],quality={'synthetic_fixture_only':True})
        path=shadow/PREFIX/'release.json';path.write_text(json.dumps(release))
        manifest=read_release_manifest(root)
        manifest['datasets'][0]['release_index_reference']=dict(path=str(path.relative_to(shadow)),sha256=digest(path))
        write_release_manifest(shadow,manifest)
        reader=CryptoOKX1m(storage_root=shadow)
        self.assertEqual(reader.symbols(),['ETH-USDT-SWAP','SOL-USDT-SWAP'])
        page=reader.page('ETH-USDT-SWAP',start_ms=old[0]['time'],end_ms=old[-1]['time']+M,max_rows=3)
        next_page=reader.page('ETH-USDT-SWAP',start_ms=old[0]['time'],end_ms=old[-1]['time']+M,
            max_rows=3,cursor=page['cursor'])
        self.assertEqual((page['rows'],next_page['rows']),(3,3))
        self.assertGreater(next_page['table']['time'][0].as_py(),page['table']['time'][-1].as_py())
        self.assertEqual(reader.coverage('SOL-USDT-SWAP')['rows'],1)
        self.assertEqual(len((root/'overlap.jsonl').read_bytes().splitlines()),5)
        self.assertTrue(any(kind=='decode_bytes' for kind,n in charges))

    def test_actual_native_revision_stops_without_releasing_or_deleting_old(self):
        root,payload,candidate,ref,_,_=self.make(revision=True)
        before=(root/ref['path']).read_bytes()
        with self.assertRaisesRegex(QualificationError,'ECONOMIC_OR_CAUSAL_REVISION'):
            assemble(root,ref,payload,candidate,root/'union-shadow',root/'overlap.jsonl',
                guard=lambda:None,charge=lambda *args:None)
        self.assertEqual((root/ref['path']).read_bytes(),before)
        self.assertFalse((root/'union-shadow/_primus_metadata/release_manifest.json').exists())

    def test_old_reference_drift_refuses_before_any_output(self):
        root,payload,candidate,ref,_,_=self.make();ref=dict(ref,sha256='d'*64)
        with self.assertRaisesRegex(QualificationError,'OLD_CURRENT_REFERENCE'):
            assemble(root,ref,payload,candidate,root/'union-shadow',root/'overlap.jsonl',
                guard=lambda:None,charge=lambda *args:None)
        self.assertFalse((root/'union-shadow').exists())

    def test_retained_writer_rejects_overwrite_and_preserves_amount24(self):
        root,_,_,_,fresh,_=self.make();(root/'retained').mkdir()
        first=write_canonical_rows(root,'retained/part-00000000.parquet',fresh,
            guard=lambda:None,charge=lambda *args:None)
        self.assertTrue(first['native_codec_validated'])
        with self.assertRaises(FileExistsError):
            write_canonical_rows(root,'retained/part-00000000.parquet',fresh,
                guard=lambda:None,charge=lambda *args:None)
        wrong=deepcopy(fresh);wrong[0]['invented']=None
        with self.assertRaisesRegex(QualificationError,'EXACT_FIELDS'):
            write_canonical_rows(root,'retained/part-00000001.parquet',wrong,
                guard=lambda:None,charge=lambda *args:None)


if __name__=='__main__':unittest.main()
