"""Tiny planning fences; NOT native/host/exchange/commissioning evidence."""
from copy import deepcopy
from dataclasses import asdict
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument,MINUTE,DAY
from tools.okx_overnight import f_finish_f4_cycle as c
from tools.okx_overnight.f_finish_f4_venue import Frontier,Window
from tools.okx_overnight import f_finish_f4_trade_window as t

START=1794412800000


class CyclePlanTests(unittest.TestCase):
    def profile(self,kind='index',identity='ETH-USD',**extra):
        return dict(kind=kind,identity=identity,start_ms=START-100*MINUTE,end_ms=START+90*MINUTE,
            last_event_ms=START,bar='1m',price_role='INDEX',series_kind='realized_funding',
            rate_role='borrow',native_rate_basis='native',product_scope='native',
            parts=[dict(min_ms=START-26045,max_ms=START,rows=800)],**extra)

    def test_sparse_funding_overlaps_actual_event_and_extends_without_calling_it_minute_grid(self):
        profile=self.profile('funding','ETH-USDT-SWAP')
        request=c.core_request(profile,now_ms=START+1000*MINUTE)
        self.assertEqual(request.start_ms,START);self.assertEqual(request.end_ms,START+998*MINUTE)
        self.assertLess(request.start_ms,profile['end_ms']);self.assertGreater(request.end_ms,profile['end_ms'])
        self.assertLess(START+8*60*MINUTE,request.end_ms)

    def test_no_failed_a1_bar_mark_or_unreleased_core_identity(self):
        for kind,identity in (('bars','ETH-USDT'),('mark','ETH-USDT-SWAP'),('funding','BTC-USDT-SWAP')):
            with self.subTest(kind=kind),self.assertRaises(QualificationError):
                c.core_request(self.profile(kind,identity),now_ms=START+1000*MINUTE)

    def test_too_old_sparse_native_event_cannot_jump_over_unproved_overlap(self):
        profile=self.profile('funding','ETH-USDT-SWAP');profile['end_ms']=START+14*DAY
        with self.assertRaisesRegex(QualificationError,'OVERLAP'):
            c.core_request(profile,now_ms=START+15*DAY)

    def test_sparse_event_time_bound_is_original_n04_policy_not_a_page_or_coverage_waiver(self):
        for kind,identity in (('funding','ETH-USDT-SWAP'),('borrow','ETH')):
            request=c.core_request(self.profile(kind,identity),now_ms=START+20*DAY)
            self.assertEqual(request.end_ms-request.start_ms,14*DAY)
        request=c.core_request(self.profile(),now_ms=START+20*DAY)
        self.assertEqual(request.end_ms-request.start_ms,300*MINUTE)
        request=c.core_request(self.profile('trades','ETH-USDT'),now_ms=START+20*DAY)
        self.assertLess(request.end_ms-request.start_ms,300*MINUTE)

    def test_open_current_minute_is_not_fetch_eligible(self):
        self.assertIsNone(c.core_request(self.profile(),now_ms=START+91*MINUTE))
        with self.assertRaisesRegex(QualificationError,'CLOSED_CLOCK'):
            c.core_request(self.profile(),now_ms=START+89*MINUTE)

    def test_native_trades_millisecond_tail_keeps_same_ms_ids_scope(self):
        profile=self.profile('trades','ETH-USDT');profile['last_event_ms']+=12345
        profile['parts'][0].update(min_ms=profile['last_event_ms']-26045,max_ms=profile['last_event_ms'])
        request=c.core_request(profile,now_ms=START+1000*MINUTE)
        self.assertEqual(request.kind,'trades');self.assertEqual(request.start_ms,profile['last_event_ms'])
        self.assertEqual(request.end_ms-profile['end_ms'],26045*64//799)

    def test_quiet_trade_hint_extends_only_end_never_moves_start_or_public_frontier(self):
        profile=self.profile('trades','ETH-USDT');profile['end_ms']=START+100
        first=c.core_request(profile,now_ms=START+1000*MINUTE)
        hint=t.sizing_hint(profile,first,dict(actual_audit='fixture-only'))
        second=c.core_request(profile,now_ms=START+1000*MINUTE,trade_hint=hint)
        self.assertEqual(first.start_ms,second.start_ms)
        self.assertGreater(second.end_ms,first.end_ms)
        self.assertFalse(hint['accepted_frontier_advanced']);self.assertFalse(hint['consumer_released'])
        for key,value in (('profile_sha256','a'*64),('checked_end_ms',first.start_ms+301*MINUTE),
                ('next_step_ms',True),('accepted_frontier_advanced',True),('unknown',1)):
            bad=dict(hint);bad[key]=value
            with self.subTest(key=key),self.assertRaisesRegex(QualificationError,'HINT_BOUND'):
                c.core_request(profile,now_ms=START+1000*MINUTE,trade_hint=bad)

    def test_density_uses_densest_tail_shard_and_keeps_same_ms_lower_bound(self):
        profile=self.profile('trades','ETH-USDT');profile['end_ms']=START+100
        profile['parts'].append(dict(min_ms=START,max_ms=START,rows=100))
        value=c.core_request(profile,now_ms=START+1000*MINUTE)
        self.assertEqual((value.start_ms,value.end_ms),(START,START+101))
        profile['end_ms']=START+300*MINUTE
        with self.assertRaisesRegex(QualificationError,'CANNOT_JUMP'):
            c.core_request(profile,now_ms=START+1000*MINUTE)

    def test_mixed_native_cadence_keeps_daily_idle_while_minute_is_active(self):
        now=START//DAY*DAY+100*MINUTE
        def tail(public,kind,identity,bar=None):
            stamp=now-5*MINUTE if bar=='1m' else now//DAY*DAY if bar else now-1000
            return dict(last_observed_event_ms=stamp,physical=[])
        with patch.object(c.PublicHistory,'liquidity_tail',side_effect=tail):
            pages,proofs=c.native_windows(object(),now_ms=now)
        self.assertEqual([p.kind for p in pages],['candles_1m'])
        self.assertEqual([p['status'] for p in proofs],
            ['IDLE_NO_NEW_CLOSED_WINDOW','ACTIVE','IDLE_NO_NEW_CLOSED_WINDOW'])
        self.assertTrue(all(p['maximum_is_not_complete_through'] for p in proofs))

    def test_all_idle_creates_no_journal_projector_or_fake_frontier(self):
        cycle=object.__new__(c.Cycle);cycle.s=SimpleNamespace(reg={})
        cycle.plan_clock=START+91*MINUTE;cycle.native=()
        with patch.object(c,'PublicHistory',side_effect=AssertionError('NO_READER_OR_WRITER')):
            result=cycle.history([self.profile()]);liquidity=cycle.liquidity()
        self.assertIsNone(result['bundle']);self.assertEqual(result['changes'],[])
        self.assertEqual(liquidity['new_rows'],0);self.assertFalse(liquidity['accepted_frontier_advanced'])

    def test_window_annotations_cannot_turn_private_request_into_green_release(self):
        frontier=Frontier('minute',Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT',None),
            START-10*MINUTE,START,'a'*64,'b'*64)
        window=Window(frontier,START-5*MINUTE,START+5*MINUTE);doc=window.document()
        self.assertEqual(c.window(doc),window)
        for key,value in (('consumer_released',True),('accepted_frontier_advanced',True),('source_empty_is_eof',True)):
            changed=deepcopy(doc);changed[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):c.window(changed)

    def test_no_arbitrary_session_or_import_side_effect_grants(self):
        with self.assertRaisesRegex(QualificationError,'ACTUAL_ADMITTED'):c.Cycle(object())
        self.assertEqual(c.VENUE_COUNTS,{c.OHLCV_ID:5,c.METRICS_ID:5,c.DAILY_ID:531})
        self.assertEqual(len(c.CORE_SCOPE),8)


class CycleVenueCompositionNativeTests(unittest.TestCase):
    """Generated TEMP native IO, not exchange/host/user/release acceptance."""
    def test_multiple_symbols_four_metrics_and_daily_use_original_single_window_audits(self):
        import json
        import sqlite3
        from decimal import Decimal
        from tests.okx_f4_cycle_venue_fixture import composed
        with composed() as fixture:
            output=fixture.instance.venues(fixture.entries,fixture.descriptors)
            self.assertEqual({value['dataset_id'] for value in output},{c.OHLCV_ID,c.METRICS_ID,c.DAILY_ID})
            self.assertEqual(len(fixture.model.calls),8)
            self.assertEqual(len(fixture.model.journals),8)
            roots={journal.root for journal in fixture.model.journals}
            self.assertEqual(len(roots),8)
            for journal in fixture.model.journals:
                self.assertTrue(journal.lock.closed)
                with sqlite3.connect((journal.root/'journal.sqlite').as_uri()+'?mode=ro',uri=True) as db:
                    self.assertEqual(db.execute('SELECT count(*) FROM windows').fetchone()[0],1)
                    self.assertEqual(db.execute('SELECT count(*) FROM f4_window_cycles').fetchone()[0],1)
            for value in output:
                self.assertFalse(value['index']['consumer_released'])
                path=fixture.instance.candidate/value['descriptor']['path']
                descriptor=json.loads(path.read_bytes())
                self.assertTrue(descriptor['private_candidate_not_released'])
                proof=fixture.instance.candidate/descriptor['incremental_source_reference']['path']
                report=json.loads(proof.read_bytes())
                if value['dataset_id']==c.METRICS_ID:
                    self.assertEqual(len(report['groups'][0]['source_reports']),4)
                    row=report['groups'][0]['public_proof']['rows'][0]
                    self.assertIsInstance(row['count_long_short_ratio'],str)
                    self.assertEqual(Decimal(row['count_long_short_ratio']),Decimal('1.05'))
                    self.assertIsNone(row['sum_taker_long_short_vol_ratio'])
                else:
                    row=report['groups'][0]['public_proof']['rows'][0]
                    self.assertIsInstance(row['close'],str)
                    self.assertEqual(Decimal(row['close']),Decimal('3001'))
            self.assertEqual((fixture.storage/'_primus_metadata/release_manifest.json').read_bytes(),fixture.manifest_raw)
            self.assertEqual(fixture.finite.execute('SELECT gets,state FROM reservations WHERE token=?',
                (fixture.token,)).fetchone(),(8,'PENDING'))

    def test_production_composition_releases_previous_group_locks_and_all_journals_on_failure(self):
        from tests.okx_f4_cycle_venue_fixture import composed
        with composed() as fixture:
            fixture.instance.venues(fixture.entries,fixture.descriptors)
            self.assertEqual(fixture.model.maximum_open,4)
            self.assertTrue(all(journal.lock.closed for journal in fixture.model.journals))
        for fail_at,calls in ((1,1),(4,6)):
            with self.subTest(fail_audit_at=fail_at),composed(fail_audit_at=fail_at) as fixture:
                with self.assertRaisesRegex(RuntimeError,'FIXTURE_ORIGINAL_AUDITOR_FAILURE'):
                    fixture.instance.venues(fixture.entries,fixture.descriptors)
                self.assertEqual(len(fixture.model.calls),calls)
                self.assertTrue(all(journal.lock.closed for journal in fixture.model.journals))
                self.assertEqual((fixture.storage/'_primus_metadata/release_manifest.json').read_bytes(),fixture.manifest_raw)
                self.assertEqual(list(fixture.instance.candidate.rglob('release.json')),[])


if __name__=='__main__':unittest.main()
