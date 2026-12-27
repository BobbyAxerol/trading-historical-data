"""Tiny generated fixtures; not actual V06 writer/codec/store acceptance."""
from dataclasses import asdict
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument, MINUTE
from collectors.okx.venue_journal import Request, encoded
from collectors.okx.venue_native_rest import MinuteRequest
from collectors.okx.venue_page_acceptance import COLUMNS, audit_page, read_and_audit_page

STAMP = 1793491200000


def fixture(*, kind='minute', records=None, unchanged=0, revisions=0):
    instrument = asdict(Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT'))
    request = (MinuteRequest if kind == 'minute' else Request)(kind, instrument, STAMP, STAMP+5*MINUTE)
    if records is None:
        records = [[str(STAMP+MINUTE), '3000', '3002', '2999', '3001', '10', '.1', '300.1', '1']]
    binding = hashlib.sha256(encoded(asdict(request))).hexdigest()
    response = encoded(dict(code='0', data=records)); source = hashlib.sha256(response).hexdigest()
    document = dict(binding=binding, cursor=None, observed_at_ms=STAMP+30*MINUTE, response=response.decode())
    raw = encoded(document); normalized=[]
    for original in records:
        row=request.normalize(original, observed_ms=document['observed_at_ms'], source_sha256=source)
        if row is not None and request.start_ms <= row['time'] < request.end_ms:
            normalized.append({k: row.get(k) for k in COLUMNS})
    normalized.sort(key=lambda r:r['time'])
    rows=normalized[unchanged:]
    prefix=binding+'/page-000000'
    page=dict(binding=binding, ordinal=0, raw_path=prefix+'.json', raw_sha=hashlib.sha256(raw).hexdigest(),
        part_path=prefix+'.parquet' if rows else None, part_sha='b'*64 if rows else None,
        selected=len(normalized), written=len(rows), unchanged=unchanged, revisions=revisions,
        min_ms=min(int(r[0]) for r in records) if records else None,
        max_ms=max(int(r[0]) for r in records) if records else None)
    return raw,rows,page,request


class PageProjectionTests(unittest.TestCase):
    def test_exact_projection_keeps_native_base_quote_and_no_release_claim(self):
        result=audit_page(*fixture())
        row=result['normalized_source_rows'][0]
        self.assertEqual((row['volume_native'],row['volume'],row['quote_volume']),
            (Decimal('10'),Decimal('.1'),Decimal('300.1')))
        self.assertEqual(result['source_disposition'],'PAGE_COMMITTED_NOT_COMPLETE')
        self.assertEqual(result['written_source_times'], [STAMP+MINUTE])
        self.assertFalse(result['data_accepted']);self.assertFalse(result['source_history_complete'])

    def test_original_order_may_descend_but_retained_part_must_be_sorted(self):
        raw,rows,page,request=fixture(records=[
            [str(STAMP+i*MINUTE),'3','4','2','3','10','1','3','1'] for i in (2,1)])
        self.assertEqual(audit_page(raw,rows,page,request)['written_rows'],2)
        with self.assertRaisesRegex(QualificationError,'ORDER_AND_UNIQUE'):
            audit_page(raw,list(reversed(rows)),page,request)

    def test_wrong_raw_hash_request_binding_or_relative_path_fails(self):
        for key,value in [('raw_sha','c'*64),('binding','d'*64),('raw_path','../escape.json'),
                ('part_path','/tmp/escape.parquet'),('ordinal',True),('written',True)]:
            raw,rows,page,request=fixture();page[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):
                audit_page(raw,rows,page,request)

    def test_native_value_provenance_or_clock_tampering_refused(self):
        for key,value in [('volume',Decimal('10')),('quote_volume',Decimal('301')),
                ('source_sha256','c'*64),('raw_json','[]'),('ingested_at',STAMP),
                ('known_from_ms',STAMP),('volume_unit','CONTRACTS')]:
            raw,rows,page,request=fixture();rows[0][key]=value
            with self.subTest(key=key),self.assertRaisesRegex(QualificationError,'PROVENANCE'):
                audit_page(raw,rows,page,request)

    def test_float_int_decimal_nan_and_unknown_schema_columns_refused(self):
        for key,value in [('volume',.1),('volume',1),('volume',Decimal('NaN')),('time',True),('close','3001')]:
            raw,rows,page,request=fixture();rows[0][key]=value
            with self.subTest(key=key,value=value),self.assertRaises(QualificationError):
                audit_page(raw,rows,page,request)
        raw,rows,page,request=fixture();rows[0]['unknown']=None
        with self.assertRaisesRegex(QualificationError,'SCHEMA_COLUMNS'):
            audit_page(raw,rows,page,request)

    def test_overlap_source_rows_are_not_discarded_when_no_part_was_written(self):
        result=audit_page(*fixture(unchanged=1))
        self.assertEqual(result['written_rows'],0)
        self.assertEqual(result['unchanged_rows_require_global_reconciliation'],1)
        self.assertEqual(len(result['normalized_source_rows']),1)
        self.assertEqual(result['written_source_times'], [])

    def test_revision_stays_blocking_not_last_write_wins_acceptance(self):
        result=audit_page(*fixture(revisions=1))
        self.assertTrue(result['revision_blocks_clean_candidate'])
        self.assertFalse(result['data_accepted'])

    def test_empty_response_is_unresolved_not_eof(self):
        result=audit_page(*fixture(records=[]))
        self.assertEqual(result['source_disposition'],'SOURCE_EMPTY_UNRESOLVED')
        self.assertFalse(result['empty_means_eof'])

    def test_unconfirmed_bars_and_source_outside_window_are_not_retained(self):
        values=[[str(STAMP-60000),'3','4','2','3','10','1','3','1'],
            [str(STAMP+MINUTE),'3','4','2','3','10','1','3','0']]
        result=audit_page(*fixture(records=values))
        self.assertEqual(result['normalized_source_rows'],[])
        self.assertEqual(result['source_disposition'],'REQUEST_BOUNDARY_REACHED')
        self.assertFalse(result['data_accepted'])

    def test_bounds_counts_duplicate_source_keys_and_missing_part_block(self):
        raw,rows,page,request=fixture();page['min_ms']-=MINUTE
        with self.assertRaisesRegex(QualificationError,'SOURCE_BOUNDS'):
            audit_page(raw,rows,page,request)
        raw,rows,page,request=fixture();page['part_path']=None
        with self.assertRaisesRegex(QualificationError,'PART_PATH_PIN'):
            audit_page(raw,rows,page,request)
        original=[str(STAMP+MINUTE),'3','4','2','3','10','1','3','1']
        raw,rows,page,request=fixture(records=[original,original])
        with self.assertRaisesRegex(QualificationError,'DUPLICATE_NATIVE_KEYS'):
            audit_page(raw,rows,page,request)

    def test_native_metric_uses_the_same_exact_auditor_not_a_candle_alias(self):
        result=audit_page(*fixture(kind='open_interest',records=[[str(STAMP),'10','.1','300']]))
        row=result['normalized_source_rows'][0]
        self.assertEqual(row['sum_open_interest'],Decimal('.1'))
        self.assertEqual(row['open_interest_contracts'],Decimal('10'))
        self.assertEqual(row['open_interest_value_unit'],'USD')

    def test_daily_request_cannot_enter_v06_audit(self):
        raw,rows,page,request=fixture()
        daily=Request('daily',request.instrument,request.start_ms,request.end_ms)
        with self.assertRaisesRegex(QualificationError,'ONLY_CAPTURED'):
            audit_page(raw,rows,page,daily)

    def test_unknown_cursor_and_source_error_are_not_successful_pages(self):
        raw,rows,page,request=fixture()
        for change in ({'cursor':'not-a-cursor'}, {'cursor':str(request.end_ms+MINUTE)},
                {'response':'{"code":"50047","data":[]}'}, {'unexpected':0}):
            import json
            doc=json.loads(raw);doc.update(change);bad=encoded(doc)
            changed=dict(page,raw_sha=hashlib.sha256(bad).hexdigest())
            with self.subTest(change=change),self.assertRaises(QualificationError):
                audit_page(bad,rows,changed,request)

    def test_later_minute_page_reuses_native_cursor_grid_validation(self):
        raw,rows,page,request=fixture()
        page=dict(page,ordinal=1,
            raw_path=page['raw_path'].replace('000000','000001'),
            part_path=page['part_path'].replace('000000','000001'))
        doc=json.loads(raw)
        for offset in (0,1):
            doc['cursor']=str(STAMP+3*MINUTE+offset)
            raw=encoded(doc);page['raw_sha']=hashlib.sha256(raw).hexdigest()
            if offset:
                with self.assertRaisesRegex(QualificationError,'NATIVE_MINUTE_CURSOR'):
                    audit_page(raw,rows,page,request)
            else:
                self.assertEqual(audit_page(raw,rows,page,request)['ordinal'],1)


class ReadOnlyPageTests(unittest.TestCase):
    def fixture_on_disk(self,root):
        raw,rows,page,request=fixture(records=[])
        folder=root/page['binding'];folder.mkdir();(root/page['raw_path']).write_bytes(raw)
        return raw,rows,page,request

    def test_uses_no_database_and_one_accounted_read_for_empty_synthetic_page(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);raw,_,page,request=self.fixture_on_disk(root);charged=[];calls=[]
            result=read_and_audit_page(root,page,request,guard=lambda:None,
                charge=lambda kind,size:charged.append((kind,size)),terminal_guard=lambda:calls.append('synthetic'))
            self.assertEqual(charged,[('read_bytes',len(raw))]);self.assertEqual(len(calls),2)
            self.assertEqual(result['source_disposition'],'SOURCE_EMPTY_UNRESOLVED')
            self.assertEqual(sorted(p.name for p in root.iterdir()),[page['binding']])

    def test_live_or_unqualified_writer_guard_stops_before_file_open(self):
        _,_,page,request=fixture(records=[])
        def refused():raise RuntimeError('WRITER_STILL_RUNNING')
        with patch('collectors.okx.venue_page_acceptance.os.open') as opened:
            with self.assertRaisesRegex(RuntimeError,'STILL_RUNNING'):
                read_and_audit_page('/not/read',page,request,guard=lambda:None,
                    charge=lambda *args:None,terminal_guard=refused)
            opened.assert_not_called()

    def test_budget_refusal_precedes_bytes_and_symlink_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);_,_,page,request=self.fixture_on_disk(root)
            def refused(*args):raise RuntimeError('READ_BUDGET_EXHAUSTED')
            with self.assertRaisesRegex(RuntimeError,'BUDGET_EXHAUSTED'):
                read_and_audit_page(root,page,request,guard=lambda:None,charge=refused,terminal_guard=lambda:None)
            source=root/page['raw_path'];target=root/'retained-source';source.rename(target);source.symlink_to(target)
            with self.assertRaisesRegex(QualificationError,'PHYSICAL_MEMBER'):
                read_and_audit_page(root,page,request,guard=lambda:None,charge=lambda *a:None,terminal_guard=lambda:None)

    def test_mutation_after_stat_is_detected_even_when_size_is_unchanged(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);raw,_,page,request=self.fixture_on_disk(root)
            def mutate(*args):(root/page['raw_path']).write_bytes(raw[:-1]+b' ')
            with self.assertRaisesRegex(QualificationError,'IDENTITY_OR_HASH'):
                read_and_audit_page(root,page,request,guard=lambda:None,charge=mutate,terminal_guard=lambda:None)

    def test_parent_swap_to_symlink_before_open_is_refused_without_read(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);_,_,page,request=self.fixture_on_disk(root);charged=[]
            original_open=os.open
            def swapped(path,flags,*args,**kwargs):
                if path==page['binding'] and kwargs.get('dir_fd') is not None:
                    source=root/page['binding'];target=root/'retained-binding'
                    source.rename(target);source.symlink_to(target,target_is_directory=True)
                return original_open(path,flags,*args,**kwargs)
            with patch('collectors.okx.venue_page_acceptance.os.open',side_effect=swapped):
                with self.assertRaises((OSError,QualificationError)):
                    read_and_audit_page(root,page,request,guard=lambda:None,
                        charge=lambda *args:charged.append(args),terminal_guard=lambda:None)
            self.assertEqual(charged,[])

    def test_fifo_member_open_is_nonblocking_and_refused_before_read(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);_,_,page,request=self.fixture_on_disk(root);charged=[]
            source=root/page['raw_path'];source.unlink();os.mkfifo(source)
            original_open=os.open;leaf_flags=[]
            def checked(path,flags,*args,**kwargs):
                if path==source.name and kwargs.get('dir_fd') is not None:
                    leaf_flags.append(flags)
                    self.assertTrue(flags & os.O_NONBLOCK,'FIFO open must never block')
                return original_open(path,flags,*args,**kwargs)
            with patch('collectors.okx.venue_page_acceptance.os.open',side_effect=checked):
                with self.assertRaisesRegex(QualificationError,'REGULAR_SAME_DEVICE'):
                    read_and_audit_page(root,page,request,guard=lambda:None,
                        charge=lambda *args:charged.append(args),terminal_guard=lambda:None)
            self.assertEqual(len(leaf_flags),1);self.assertEqual(charged,[])

    def test_parent_swap_after_decode_is_rejected_even_with_same_leaf_inode(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);_,_,page,request=self.fixture_on_disk(root);calls=[]
            def terminal():
                calls.append('synthetic')
                if len(calls)==2:
                    source=root/page['binding'];target=root/'retained-binding'
                    source.rename(target);source.symlink_to(target,target_is_directory=True)
            with self.assertRaisesRegex(QualificationError,'PHYSICAL_IDENTITY_CHANGED'):
                read_and_audit_page(root,page,request,guard=lambda:None,
                    charge=lambda *args:None,terminal_guard=terminal)


if __name__=='__main__':unittest.main()
