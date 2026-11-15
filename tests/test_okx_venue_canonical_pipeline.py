"""Generated SQLite + injected page/codec receipts, not payload acceptance."""
from copy import deepcopy
from dataclasses import asdict,replace
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_canonical_candidate import Candidate,initialize
from collectors.okx.venue_canonical_pipeline import stream_candidate
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_page_acceptance import audit_page,request_binding
from collectors.okx.venue_readonly_inventory import open_inventory
from tests.test_okx_venue_canonical_batches import complete_chain
from tests.test_okx_venue_canonical_candidate import receipt
from tests.test_okx_venue_current_acceptance import current_rows
from tests.test_okx_venue_page_acceptance import STAMP
from tests.test_okx_venue_readonly_inventory import create,db_pin
from tests.test_okx_venue_window_acceptance import state_for
from tools.okx_overnight.night_n2_release_data import create_index


def listed_chain():
    result=[]
    for raw,rows,page,request in complete_chain():
        request=replace(request,instrument={**request.instrument,'listed_ms':STAMP-60000})
        binding=request_binding(request)[0]
        doc=json.loads(raw);doc['binding']=binding;raw=encoded(doc)
        page=deepcopy(page);prefix=f"{binding}/page-{page['ordinal']:06d}"
        page.update(binding=binding,raw_path=prefix+'.json',raw_sha=hashlib.sha256(raw).hexdigest(),
            part_path=prefix+'.parquet' if page['written'] else None)
        result.append((raw,rows,page,request))
    return result


class CanonicalPipelineTests(unittest.TestCase):
    def run_generated(self,*,quarantined=frozenset(),orphan=False,pending=False,unlisted=False):
        parts=complete_chain() if unlisted else listed_chain();request=parts[0][3]
        binding=request_binding(request)[0];state=state_for(parts);calls=[]
        with tempfile.TemporaryDirectory() as directory,tempfile.TemporaryDirectory() as candidate_directory:
            root=Path(directory);create(root,parts=parts,state=state)
            locators={}
            for part in parts:
                proof=audit_page(*part);values=current_rows(proof,part[2],part[3])
                locators.update({stamp:values[stamp] for stamp in proof['written_source_times']})
            with sqlite3.connect(root/'journal.sqlite') as db:
                db.executemany('INSERT INTO current_events VALUES(?,?,?,?,?,?)',
                    (tuple(value.values()) for value in locators.values()))
                if orphan:
                    row=dict(next(iter(locators.values())));row['event_key']=str(STAMP-60000)
                    db.execute('INSERT INTO current_events VALUES(?,?,?,?,?,?)',tuple(row.values()))
                if pending:
                    other=replace(request,start_ms=request.end_ms,end_ms=request.end_ms+60000)
                    key=request_binding(other)[0]
                    db.execute('INSERT INTO windows VALUES(?,?,?,?,?,?)',
                        (key,encoded(asdict(other)).decode(),state['series'],None,0,'IN_PROGRESS'))
                    db.execute('INSERT INTO pending VALUES(?,?,?)',(key,0,'f'*64))
            before=db_pin(root)
            # Never create a sink or SQLite journal inside the admitted source
            # root: the original root-identity guard must remain unchanged.
            candidate_db=create_index(Path(candidate_directory)/'candidate.sqlite')
            try:
                initialize(candidate_db)
                candidate=Candidate(candidate_db,
                    prefix='crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=F-generated',
                    write=receipt,guard=lambda:None)
                def original(page,bound):
                    calls.append(page['ordinal'])
                    return audit_page(*parts[page['ordinal']])
                with open_inventory(root,before,kind='minute',guard=lambda:None,
                        terminal_guard=lambda:None,charge=lambda *args:None) as inventory:
                    try:
                        result=stream_candidate(inventory,{binding:request},candidate,
                            quarantined_symbols=quarantined,original=original,witness=lambda row:None)
                    finally:self.assertEqual(db_pin(root),before)
                self.assertEqual(calls,[0,1,2])
                return result
            except QualificationError:
                self.last_calls=calls
                raise
            finally:candidate_db.close()

    def test_original_global_current_and_bounded_candidate_are_connected(self):
        report=self.run_generated()
        self.assertTrue(report['original']['global_current_cardinality_verified'])
        self.assertEqual(report['original']['page_current_rows_checked'],7)
        self.assertEqual((report['candidate']['windows'],report['candidate']['rows']),(1,5))
        self.assertFalse(report['data_accepted']);self.assertFalse(report['consumer_released'])

    def test_quarantine_blocks_before_any_page_or_output(self):
        with self.assertRaisesRegex(QualificationError,'QUARANTINE_PENDING'):
            self.run_generated(quarantined=frozenset({'ETH-USDT-SWAP'}))
        self.assertEqual(self.last_calls,[])

    def test_pending_other_window_blocks_same_native_series(self):
        with self.assertRaisesRegex(QualificationError,'QUARANTINE_PENDING'):
            self.run_generated(pending=True)
        self.assertEqual(self.last_calls,[])

    def test_unknown_listing_never_gets_synthetic_source_proof(self):
        with self.assertRaisesRegex(QualificationError,'QUARANTINE_PENDING'):
            self.run_generated(unlisted=True)
        self.assertEqual(self.last_calls,[])

    def test_global_orphan_still_blocks_even_after_private_window_close(self):
        with self.assertRaisesRegex(QualificationError,'GLOBAL_COMMITTED_CARDINALITY'):
            self.run_generated(orphan=True)
        self.assertEqual(self.last_calls,[0,1,2])


if __name__=='__main__':unittest.main()
