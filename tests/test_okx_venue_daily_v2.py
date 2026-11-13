from dataclasses import asdict
from decimal import Decimal,localcontext
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY,Instrument
from collectors.okx.venue_daily_v2 import VenueJournalDailyV2,daily_schema,daily_table_for_query,retained_or_ingest_v2
from collectors.okx.venue_journal import Request,VenueJournal,schema
from collectors.okx.venue_r2_state import BUDGET,PRIOR_CPU,PREP_CPU,RUNTIME_CPU,READ_CAP,R2Transport
from tests.test_okx_venue_journal import STAMP,candle,envelope,request

LARGE='1720715375230781'


def large_candle(stamp=STAMP):
    row=candle(stamp);row[5]=LARGE;return row


def spot(start=STAMP-10*DAY,end=STAMP+DAY,listed=None):
    return Request('daily',asdict(Instrument('BABYDOGE-USDT','SPOT','BABYDOGE','USDT',listed_ms=listed)),start,end)


class DailyTests(unittest.TestCase):
    def setUp(self):self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
    def tearDown(self):self.tmp.cleanup()
    def journal(self,**kwargs):return VenueJournalDailyV2(self.root/'journal',guard=lambda:None,**kwargs)
    def test_old_schema_not_mutated_new_schema_explicit(self):
        self.assertEqual(schema().field('volume').type.scale,24)
        self.assertEqual(daily_schema().field('volume').type.scale,18)
        self.assertEqual(daily_schema().metadata[b'contract'],b'hmd-okx-venue-private-daily-v2')
        self.assertEqual(daily_schema().metadata[b'consumer_release'],b'false')
    def test_300_large_integer_rows_exact_parquet_duckdb(self):
        import pyarrow.parquet as pq
        import duckdb
        req=spot(start=STAMP-400*DAY)
        rows=[large_candle(STAMP-i*DAY) for i in range(300)]
        with self.journal() as journal:
            binding=journal.window(req);result=journal.ingest(binding,envelope(rows),observed_ms=STAMP+DAY)
            self.assertEqual(result['written'],300);self.assertEqual(journal.audit(binding)['rows'],300)
            part=next(journal.root.rglob('*.parquet'));table=pq.read_table(part)
            self.assertEqual(table['volume'][0].as_py(),Decimal(LARGE))
            with duckdb.connect(config={'threads':1,'memory_limit':'128MB','max_temp_directory_size':'0B'}) as db:
                db.register('rows',daily_table_for_query(table))
                count,maximum,total=db.execute('SELECT COUNT(*),MAX(volume),SUM(volume) FROM rows').fetchone()
            with localcontext() as ctx:ctx.prec=80;expected=Decimal(LARGE)*300
            self.assertEqual((count,maximum,total),(300,Decimal(LARGE),expected))
    def test_retained_v1_failure_recovered_without_get_or_raw_rewrite(self):
        with VenueJournal(self.root/'journal',guard=lambda:None) as old:
            binding=old.window(spot())
            import pyarrow as pa
            with self.assertRaises(pa.ArrowInvalid):old.ingest(binding,envelope([large_candle()]),observed_ms=STAMP+DAY)
            path=old.pending_path(binding);original=path.read_bytes();stat=path.stat()
        with self.journal() as journal:
            result,blocked=retained_or_ingest_v2(journal,binding,self.root/'q')
            self.assertIsNone(blocked);self.assertEqual(result['written'],1)
            self.assertEqual(path.read_bytes(),original);self.assertEqual(path.stat().st_mtime_ns,stat.st_mtime_ns)
            self.assertEqual(journal.db.execute('SELECT COUNT(*) FROM pending').fetchone()[0],0)
    def test_mixed_old_and_new_parts_safe_before_duckdb_union(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        import duckdb
        req=spot()
        with VenueJournal(self.root/'journal',guard=lambda:None) as old:
            binding=old.window(req);old.ingest(binding,envelope([candle()]),observed_ms=STAMP+DAY)
            part=next(old.root.rglob('*.parquet'));old_bytes=part.read_bytes()
        with self.journal() as journal:
            journal.ingest(binding,envelope([large_candle(STAMP-DAY)]),observed_ms=STAMP+DAY)
            audit=journal.audit(binding);self.assertEqual(audit['rows'],2);self.assertEqual(len(audit['profiles']),2)
            self.assertEqual(part.read_bytes(),old_bytes)
            tables=[daily_table_for_query(pq.read_table(p)) for p in sorted(journal.root.rglob('*.parquet'))]
            table=pa.concat_tables(tables)
            with duckdb.connect(config={'threads':1,'memory_limit':'128MB'}) as db:
                db.register('rows',table);actual=db.execute('SELECT SUM(volume) FROM rows').fetchone()[0]
            self.assertEqual(actual,Decimal(LARGE)+12)
    def test_metric_keeps_v1_amount24(self):
        import pyarrow.parquet as pq
        with self.journal() as journal:
            binding=journal.window(request('open_interest'))
            journal.ingest(binding,envelope([[str(STAMP),'10','0.1','300']]),observed_ms=STAMP+DAY)
            table=pq.read_table(next(journal.root.rglob('*.parquet')))
            self.assertTrue(table.schema.equals(schema(),check_metadata=True));self.assertEqual(journal.audit(binding)['rows'],1)
            with self.assertRaises(QualificationError):daily_table_for_query(table)
    def test_fraction_over18_and_integer_over20_never_round(self):
        import pyarrow as pa
        for value in ('0.0000000000000000001','100000000000000000000'):
            with self.subTest(value=value),tempfile.TemporaryDirectory() as tmp:
                with VenueJournalDailyV2(Path(tmp),guard=lambda:None) as journal:
                    binding=journal.window(spot());row=candle();row[5]=value
                    with self.assertRaises(pa.ArrowInvalid):journal.ingest(binding,envelope([row]),observed_ms=STAMP+DAY)
                    self.assertEqual(journal.state(binding)['pages'],0);self.assertIsNone(journal.state(binding)['cursor'])
    def test_old_fraction24_cannot_be_lossily_cast_for_query(self):
        import pyarrow as pa
        row=spot().normalize(candle(),observed_ms=STAMP+DAY,source_sha256='0'*64)
        row['quote_volume']=Decimal('0.000000000000000000000001')
        table=pa.Table.from_pylist([row],schema=schema())
        with self.assertRaises(pa.ArrowInvalid):daily_table_for_query(table)
    def test_unknown_profile_rejected(self):
        import pyarrow as pa
        table=pa.Table.from_pylist([],schema=daily_schema()).replace_schema_metadata({b'contract':b'fake'})
        with self.assertRaises(QualificationError):daily_table_for_query(table)
    def test_crash_after_part_adopts_exact_v2_part(self):
        def fault(point):
            if point=='after_part_fsync':raise RuntimeError('crash')
        with self.journal(fault=fault) as journal:
            binding=journal.window(spot())
            with self.assertRaises(RuntimeError):journal.ingest(binding,envelope([large_candle()]),observed_ms=STAMP+DAY)
        with self.journal() as journal:
            self.assertEqual(journal.recover(binding)['written'],1)
            self.assertEqual(len(list(journal.root.rglob('*.parquet'))),1)
    def test_listing_quarantine_large_amount_uses_v2_not_old_capacity(self):
        with self.journal() as journal:
            binding=journal.window(spot(listed=STAMP))
            result,blocked=retained_or_ingest_v2(journal,binding,self.root/'q',raw=envelope([large_candle(STAMP-2*DAY)]),observed_ms=STAMP+DAY)
            self.assertIsNone(result);self.assertEqual(blocked['conflicting_rows'],1)
            self.assertFalse(blocked['cursor_advanced']);self.assertIsNone(journal.state(binding)['cursor'])
    def test_listing_cannot_hide_fraction_or_negative_ohlc(self):
        import pyarrow as pa
        with self.journal() as journal:
            binding=journal.window(spot(listed=STAMP));row=large_candle(STAMP-2*DAY);row[5]='0.0000000000000000001'
            with self.assertRaises(pa.ArrowInvalid):retained_or_ingest_v2(journal,binding,self.root/'q',raw=envelope([row]),observed_ms=STAMP+DAY)
            self.assertFalse((self.root/'q').exists())
    def test_unknown_errors_still_hard_stop(self):
        with self.journal() as journal:
            binding=journal.window(spot())
            with self.assertRaisesRegex(QualificationError,'OKX_INVALID_OHLC'):
                retained_or_ingest_v2(journal,binding,self.root/'q',raw=envelope([candle(close='99999')]),observed_ms=STAMP+DAY)
    def test_terminal_window_has_no_new_get(self):
        with self.journal() as journal:
            binding=journal.window(spot(start=STAMP));journal.ingest(binding,envelope([large_candle()]),observed_ms=STAMP+DAY)
            self.assertIsNone(journal.next_params(binding))


class AuthorityTests(unittest.TestCase):
    def test_admission_wait_preserves_deadline_without_provider_calls(self):
        from tools.run_okx_venue_v02r2_20261113 import wait_for_leases
        stamps=[];probes=[]
        def probe():
            probes.append(1)
            if len(probes)==1:raise BlockingIOError()
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as tmp, patch(
            'tools.run_okx_venue_v02r2_20261113.ROOT',Path(tmp)/'unregistered'):
            wait_for_leases(probe=probe,clock=lambda:0,sleep=stamps.append)
        self.assertEqual(stamps,[30]);self.assertEqual(len(probes),2)
    def test_admission_at_deadline_never_calls_probe(self):
        from tools.run_okx_venue_v02r2_20261113 import wait_for_leases
        from collectors.okx.venue_r2_state import DEADLINE
        with self.assertRaises(QualificationError):
            wait_for_leases(probe=lambda:self.fail('late admission'),clock=lambda:DEADLINE,sleep=lambda _:None)
    def test_failed_preparation_is_debited_inside_same_sixty_seconds(self):
        from tools.run_okx_venue_v02r2_20261113 import EXTERNAL_PREP_DEBIT
        from collectors.okx.venue_r2_state import HOST_READ_DEBIT,OLD_READ_DEBIT
        self.assertEqual(EXTERNAL_PREP_DEBIT,25)
        self.assertLess(EXTERNAL_PREP_DEBIT+25,PREP_CPU)
        self.assertEqual(HOST_READ_DEBIT+OLD_READ_DEBIT,148*1024**2)
    def test_exact_debits_no_reset_and_no_registry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);seen=[]
            def get(*args):
                state=json.loads((root/'budget.json').read_bytes());seen.append(state)
                return envelope([]),dict(http_status=200)
            transport=R2Transport(root,lambda:None,prior=BUDGET,get=get,sleep=lambda _:None)
            req=spot();transport.allowed={(req.path,req.instrument['inst_id']):req}
            transport.fetch(req.path,req.params())
            self.assertEqual(seen[0]['attempts'],385);self.assertEqual(seen[0]['response_bytes'],5237802)
            self.assertEqual(seen[0]['unknown_reserved_bytes'],2*1024**2)
            with self.assertRaises(QualificationError):transport.fetch('/api/v5/public/instruments',dict(instType='SPOT'))
            with self.assertRaises(QualificationError):R2Transport(root,lambda:None,prior=BUDGET)
    def test_fixed_cpu_deadline_caps_frozen_bundle(self):
        from collectors.okx.venue_r2_state import DEADLINE
        from tools.run_okx_venue_v02r2_20261113 import docker_argv,ROOTS,TESTS
        self.assertEqual(PRIOR_CPU+PREP_CPU+RUNTIME_CPU,1800);self.assertEqual(READ_CAP,256*1024**2)
        self.assertEqual(DEADLINE,1794573820.7070596)
        self.assertIn('tests/__init__.py',ROOTS);self.assertIn('tests.test_okx_venue_daily_v2',TESTS)
        argv=docker_argv()
        for flag,value in [('--cpus','1'),('--memory','1g'),('--memory-swap','1g'),('--pull','never'),('--restart','no')]:
            self.assertEqual(argv[argv.index(flag)+1],value)
        self.assertIn('recovery-r2/source.zip',argv[-1]);self.assertFalse(any('src=/srv/primus/src' in a for a in argv))


if __name__=='__main__':unittest.main()
