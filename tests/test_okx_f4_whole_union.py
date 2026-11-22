"""Generated state only: exact bounds and non-masking error/cleanup transport."""
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4union_authority as a, f4r_context as context
from tools.okx_overnight import f4_production18_phase as phase, f4full_measure as matching
from tools.okx_overnight import f4_failure_cleanup as cleanup
from tools.okx_overnight.f4complete_measurement_budget import safe_failure
from collectors.okx.catalog import QualificationError


class WholeUnionTests(unittest.TestCase):
    def test_exact_approval_clock_caps_and_no_market(self):
        value=a.expected()
        self.assertEqual(a.OWNER,'Duyệt F4 WHOLE-UNION QUALIFICATION đúng card')
        self.assertEqual(a.DEADLINE-a.FIRST,10800)
        self.assertLess(a.DEADLINE,a.finite.DEADLINE)
        self.assertEqual(a.PREP,a.finite.costs(cpu_millis=4500000,read_bytes=64*1024**3,output_bytes=2*1024**3))
        self.assertEqual(value['max_native_starts'],4);self.assertEqual(value['max_matching_starts'],2)
        self.assertEqual(value['market_starts'],0);self.assertIsNone(a.WORKER_TOKEN)
        self.assertEqual(a.FINITE_CAPS['cpu_millis'],198500000)
        self.assertEqual(a.STAGE_CAP,(124500000,2199023255552,84*1024**3))
        self.assertEqual(a.WHOLE_CAPS['read_bytes'],7429219680256)

    def test_total_planning_and_remaining_not_just_next_worker(self):
        self.assertEqual(a.remaining(a.FIRST),9000)
        self.assertEqual(a.remaining(a.FIRST,native=0,prep=False),4560)
        self.assertEqual(a.remaining(a.FIRST,native=0,finite_profile=False,prep=False),2730)
        self.assertLess(a.FIRST+a.remaining(a.FIRST),a.DEADLINE)
        self.assertEqual(1200+4*315+630+930+180+300,4500)
        self.assertEqual(8+8+16+24+4+4,64)

    def test_original_caps_never_mutated_or_implicitly_replaced(self):
        self.assertEqual(phase.CAPS['worker_old'],(92.677285,3528086653))
        self.assertEqual(phase.SourcePhase('worker_old').cpu_limit,92.677285)
        for name in context.UNION_CONTEXTS:
            self.assertEqual(phase.bounds('worker_old',context_name=name),(240,6*1024**3))
            self.assertEqual(phase.bounds('daily_finalizer',context_name=name),phase.CAPS['daily_finalizer'])
        self.assertEqual(phase.bounds('worker_old',context_name=context.COST_NAME),phase.CAPS['worker_old'])
        with self.assertRaises(ValueError):phase.bounds('worker_old',context_name='invented')

    def test_matching_profiles_explicit_and_parent_not_in_worker_cap(self):
        for name in context.UNION_CONTEXTS:
            self.assertEqual(matching.measurement_limits('finite',context_name=name),dict(cpu=600,read=16*1024**3,wall=1800))
            self.assertEqual(matching.measurement_limits('ongoing',context_name=name),dict(cpu=900,read=24*1024**3,wall=2400))
        self.assertEqual(matching.measurement_limits('ongoing'),dict(cpu=300,read=12*1024**3,wall=1800))

    def test_checked_receipt_must_match_current_bound_not_legacy(self):
        old=dict(cpu_limit_seconds=92.677285,read_limit_bytes=3528086653,cpu_seconds=90,read_bytes=2*1024**3)
        matching.checked_old_phase(old)
        with self.assertRaises(AssertionError):matching.checked_old_phase(old,context_name=context.UNION_NAME)
        new=dict(old,cpu_limit_seconds=240,read_limit_bytes=6*1024**3,cpu_seconds=239)
        matching.checked_old_phase(new,context_name=context.UNION_NAME)
        with self.assertRaises(AssertionError):matching.checked_old_phase(new)
        with self.assertRaises(AssertionError):matching.checked_old_phase(dict(new,cpu_seconds=240),context_name=context.UNION_NAME)

    def test_cleanup_runs_all_and_preserves_primary_identity(self):
        primary=ValueError('PRIMARY_SECRET_MUST_NOT_APPEAR');seen=[]
        def fail():seen.append('failed');raise sqlite3.OperationalError('SQL_SECRET_MUST_NOT_APPEAR')
        cleanup.finish(primary,fail,lambda:seen.append('last'))
        self.assertEqual(seen,['failed','last'])
        report=safe_failure(primary,'fixture')
        self.assertEqual(report['cleanup_failures'][0]['type'],'OperationalError')
        self.assertNotIn('SECRET',json.dumps(report))

    def test_cleanup_only_failure_is_raised_not_swallowed(self):
        first=RuntimeError('first');second=ValueError('second');seen=[]
        def one():raise first
        def two():seen.append(2);raise second
        with self.assertRaises(RuntimeError) as caught:cleanup.finish(None,one,two)
        self.assertIs(caught.exception,first);self.assertEqual(seen,[2])
        self.assertEqual(first._hmd_cleanup_failures[0]['type'],'ValueError')

    def test_scope_preserves_body_failure_even_when_close_has_latched_stop(self):
        value=phase.SourcePhase('worker_old');primary=RuntimeError('body')
        def start():value.active=True
        def close():value.active=False;raise QualificationError('latched-stop')
        with patch.object(value,'start',side_effect=start),patch.object(value,'close',side_effect=close):
            with self.assertRaises(RuntimeError) as caught:
                with value.scope():raise primary
        self.assertIs(caught.exception,primary);self.assertFalse(value.active)
        self.assertEqual(value.cleanup_failure[0]['type'],'QualificationError')

    def test_scope_start_error_still_closes_and_preserves_first(self):
        value=phase.SourcePhase('worker_old');primary=ValueError('start');seen=[]
        with patch.object(value,'start',side_effect=primary),patch.object(value,'close',side_effect=lambda:seen.append('closed')):
            with self.assertRaises(ValueError) as caught:
                with value.scope():self.fail('unreachable')
        self.assertIs(caught.exception,primary);self.assertEqual(seen,['closed'])

    def test_stream_guard_failure_not_replaced_by_cursor_cleanup(self):
        from tools.okx_overnight import f_finish_f4_liquidity_union as union
        cursor=unittest.mock.Mock();cursor.close.side_effect=sqlite3.ProgrammingError('cleanup')
        db=unittest.mock.Mock();db.execute.return_value=cursor
        primary=RuntimeError('guard')
        with self.assertRaises(RuntimeError) as caught:
            list(union._stream(db,'SELECT 1',(),limits=union.Limits(),guard=unittest.mock.Mock(side_effect=primary)))
        self.assertIs(caught.exception,primary);cursor.close.assert_called_once()

    def test_diagnostics_bounded_chain_cycle_no_exception_text(self):
        first=ValueError('FIRST_SECRET');other=RuntimeError('OTHER_SECRET')
        first.__cause__=other;other.__cause__=first
        report=safe_failure(first,'fixture')
        self.assertEqual(len(report['exception_chain']),1)
        self.assertNotIn('SECRET',json.dumps(report))

    def test_authority_absent_does_not_grant_caps(self):
        with sqlite3.connect(':memory:') as db:
            self.assertIs(a.effective_caps(db,a.parent.FINITE_CAPS),a.parent.FINITE_CAPS)
            stages={'F4':a.parent.STAGE_CAP}
            self.assertIs(a.effective_stages(db,stages),stages)

    def test_new_pricing_needs_explicit_matching_bound_and_keeps_margin(self):
        from tools.okx_overnight import f4finish_pricing as pricing
        from tests import test_okx_f4finish_pricing as fixture
        maximum,core,density=fixture.Pricing().records()
        def price(**kwargs):
            with patch.object(pricing.old,'_metrics',side_effect=[maximum,core]):
                return pricing.mode_prices([],'a'*64,density,**kwargs)
        legacy=price()
        with self.assertRaises(Exception):price(context_name=context.UNION_NAME)
        bound=dict(cpu_millis=240000,read_bytes=6*1024**3,wall_millis=300000)
        current=price(context_name=context.UNION_NAME,old_scan_bound=bound)
        self.assertEqual(current['venue']['worker']['cpu_millis']-legacy['venue']['worker']['cpu_millis'],
            2*(240000-pricing.old.millis(pricing.original.OLD_CPU)))
        self.assertEqual(current['venue']['worker']['wall_millis'],2*(300000+26000+120000+1200000))
        self.assertEqual(current['venue']['worker']['requests'],legacy['venue']['worker']['requests'])
        with self.assertRaises(Exception):price(old_scan_bound=bound)


if __name__=='__main__':unittest.main()
