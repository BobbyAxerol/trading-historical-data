"""Generated SQLite + MODELED SDK/codec only; no native/live qualification."""
from contextlib import contextmanager
from copy import deepcopy
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY
from collectors.okx.venue_views import DAILY_PRESETS
from tools.okx_overnight import f4_daily_rotation as rotation
from tools.okx_overnight import f_finish_f4_public as public
from tests.test_okx_finish_f4_index import fixture
from tests.test_okx_finish_f4_membership import row, series


def seed(db):
    """ETH new today; BTC/spot accepted in earlier MODELED rotations."""
    day = db.execute('SELECT MAX(effective_from_ms) FROM universe').fetchone()[0]
    db.execute('INSERT INTO series SELECT 3,?,?,kind,interval,rows+1,first_ms,last_ms+?,base,quote,'
        'expiry_ms,source_complete,source_disposition FROM series WHERE id=1', ('SPOT', 'ETH-USDT', DAY))
    db.execute('INSERT INTO parts SELECT 3,?,sha,bytes,rows+1,first_ms,last_ms+? FROM parts WHERE series_id=1',
        ('crypto/okx/ohlcv/MODELED-SPOT.parquet', DAY))
    db.execute('INSERT INTO coverage SELECT 3,start_ms,end_ms+?,expected+1,observed+1,missing '
        'FROM coverage WHERE series_id=1', (DAY,))
    db.execute('UPDATE series SET rows=rows+1,last_ms=last_ms+? WHERE id=2', (DAY,))
    db.execute('UPDATE parts SET rows=rows+1,last_ms=last_ms+? WHERE series_id=2', (DAY,))
    db.execute('UPDATE coverage SET end_ms=end_ms+?,expected=expected+1,observed=observed+1 WHERE series_id=2', (DAY,))
    db.execute('INSERT INTO universe VALUES(?,?,?,?,?,?)',
        ('all_crypto_usdt_spot', day, day+DAY, 'ETH-USDT', day-DAY, 0))


@contextmanager
def modeled(candidate, *, bad_pin=False, bad_row=False):
    calls = []
    class Context:
        def __init__(self):
            self.root = candidate.storage
            self.guard, self.charge = candidate.guard, candidate.charge
            self.checks = 0
        def check(self): self.checks += 1
        def reader(self, kind, instrument):
            return SimpleNamespace(snapshot_id='f'*64 if bad_pin else candidate.snapshot,
                release={'index': deepcopy(candidate.old_index)}, market=instrument.inst_type)
    context = Context()
    def rows(reader, symbol, start, end, **kwargs):
        calls.append((reader.market, symbol, start, end))
        value = row(series(symbol.split('-')[0], reader.market), time=start)
        if bad_row: value['quote_volume'] = 1.0
        return [value], {'explicit_modeled_sdk_not_native_proof': True}
    with patch.object(public, 'CycleReaders', Context), patch.object(public, '_rows', side_effect=rows):
        yield context, calls


class DailyRotationTests(unittest.TestCase):
    def test_complete_day_merges_old_and_new_cells_with_all_six_presets_and_no_old_rewrite(self):
        with fixture('daily',membership=True,rotating=True,alter_db=seed) as values:
            candidate,append,w,tail,_,_,_,before,_,_,source = values
            previous = source.read_bytes(); append()
            with modeled(candidate) as (context,calls):
                report = candidate.finalize_daily_rotation(context,now_ms=tail[0]['time']+DAY)
            self.assertEqual(report['status'], 'F4_PRIVATE_COMPLETE_ROTATED_DAY_NOT_RELEASE')
            self.assertEqual((report['new_cells'],report['old_sdk_cells']), (1,2))
            self.assertEqual(len(calls),2)
            result = candidate.finish()
            self.assertEqual(result['new_universe_rankings_created'],6)
            self.assertEqual(tuple(r['preset'] for r in result['daily_membership']['selections']),DAILY_PRESETS)
            self.assertFalse(result['daily_membership']['historical_universe_proof_verified'])
            self.assertFalse(result['consumer_released'])
            self.assertEqual(source.read_bytes(),previous)
            self.assertEqual(result['prior_metadata_counts']['universe'],len(before['universe']))

    def test_missing_series_defers_before_any_old_payload_io_and_preserves_universe(self):
        def missing(db):
            seed(db); db.execute('DELETE FROM parts WHERE series_id=2')
        with fixture('daily',membership=True,rotating=True,alter_db=missing) as values:
            candidate,append,_,tail,*_ = values; append()
            with modeled(candidate) as (context,calls):
                report = candidate.finalize_daily_rotation(context,now_ms=tail[0]['time']+DAY)
            self.assertEqual(report['missing'],['BTC-USDT-SWAP'])
            self.assertEqual(calls,[])
            result = candidate.finish()
            self.assertTrue(result['daily_membership_coverage_not_extended'])
            self.assertEqual(result['prior_metadata_counts']['universe'],result['new_metadata_counts']['universe'])

    def test_unclosed_day_defers_without_original_sdk_io(self):
        with fixture('daily',membership=True,rotating=True,alter_db=seed) as values:
            candidate,append,_,tail,*_ = values; append()
            with modeled(candidate) as (context,calls):
                report = candidate.finalize_daily_rotation(context,now_ms=tail[0]['time']+DAY-1)
            self.assertEqual(report['reason'],'PREVIOUS_DAY_NOT_CLOSED'); self.assertEqual(calls,[])
            self.assertEqual(candidate.finish()['new_universe_rankings_created'],0)

    def test_missing_preset_and_divergent_frontiers_fail_not_smaller_universe(self):
        for fault in ('missing','frontier','duplicate','known_day'):
            def alter(db):
                seed(db)
                if fault=='missing': db.execute("DELETE FROM universe WHERE preset='all_crypto_usdt_spot'")
                if fault=='frontier': db.execute("UPDATE universe SET effective_from_ms=effective_from_ms+? WHERE preset='all_crypto_usdt_spot'",(DAY,))
                if fault=='duplicate':
                    # Explicitly corrupt a generated table, not a native/source proof.
                    db.execute('ALTER TABLE universe RENAME TO previous_universe')
                    db.execute('CREATE TABLE universe AS SELECT * FROM previous_universe')
                    db.execute('DROP TABLE previous_universe')
                    db.execute("INSERT INTO universe SELECT * FROM universe WHERE preset='all_crypto_usdt_spot'")
                if fault=='known_day': db.execute("UPDATE universe SET ranking_day_ms=ranking_day_ms+1 WHERE preset='all_crypto_usdt_spot'")
            with self.subTest(fault=fault),self.assertRaises(QualificationError):
                with fixture('daily',membership=True,rotating=True,alter_db=alter): pass

    def test_ambiguous_parts_and_coverage_are_errors_not_ordinary_incomplete_day(self):
        for table in ('parts','coverage'):
            def alter(db): seed(db); db.execute('INSERT INTO '+table+' SELECT * FROM '+table+' WHERE series_id=2')
            with self.subTest(table=table),fixture('daily',membership=True,rotating=True,alter_db=alter) as values:
                candidate,append,_,tail,*_ = values; append()
                with modeled(candidate) as (context,calls):
                    with self.assertRaisesRegex(QualificationError,'AMBIGUOUS'):
                        candidate.finalize_daily_rotation(context,now_ms=tail[0]['time']+DAY)
                self.assertEqual(calls,[])
                with self.assertRaisesRegex(QualificationError,'FAILED_MEMBERSHIP'): candidate.finish()

    def test_exact_old_snapshot_and_decimal_validation_cannot_be_bypassed(self):
        for fault in ('pin','row'):
            with self.subTest(fault=fault),fixture('daily',membership=True,rotating=True,alter_db=seed) as values:
                candidate,append,_,tail,*_ = values; append()
                with modeled(candidate,bad_pin=fault=='pin',bad_row=fault=='row') as (context,calls):
                    with self.assertRaises(QualificationError):
                        candidate.finalize_daily_rotation(context,now_ms=tail[0]['time']+DAY)
                with self.assertRaisesRegex(QualificationError,'FAILED_MEMBERSHIP'): candidate.finish()

    def test_cannot_finish_rotation_without_completeness_check_or_repeat_it(self):
        with fixture('daily',membership=True,rotating=True,alter_db=seed) as values:
            candidate,append,_,tail,*_ = values; append()
            with self.assertRaisesRegex(QualificationError,'EXPLICIT_COMPLETENESS'): candidate.finish()
            with modeled(candidate) as (context,calls):
                candidate.finalize_daily_rotation(context,now_ms=tail[0]['time']+DAY)
                with self.assertRaisesRegex(QualificationError,'ONE_OPEN'):
                    candidate.finalize_daily_rotation(context,now_ms=tail[0]['time']+DAY)

    def test_insertion_failure_retains_old_universe_and_never_rewrites_source(self):
        with fixture('daily',membership=True,rotating=True,alter_db=seed) as values:
            candidate,append,_,tail,_,_,_,before,_,_,source = values; append()
            raw = source.read_bytes()
            with modeled(candidate) as (context,calls):
                candidate.finalize_daily_rotation(context,now_ms=tail[0]['time']+DAY)
            original = candidate._account
            def stop():
                if candidate.db.execute('SELECT count(*) FROM universe').fetchone()[0]>len(before['universe']):
                    raise QualificationError('MODELED_COMMIT_STOP')
                original()
            candidate._account = stop
            with self.assertRaisesRegex(QualificationError,'COMMIT_STOP'): candidate.finish()
            self.assertEqual(candidate.db.execute('SELECT * FROM universe').fetchall(),before['universe'])
            self.assertEqual(source.read_bytes(),raw)


if __name__=='__main__': unittest.main()
