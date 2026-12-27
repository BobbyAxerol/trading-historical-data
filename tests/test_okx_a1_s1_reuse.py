"""Tiny metadata tests; not actual payload reuse/source acceptance."""
import copy
import unittest

from collectors.okx.history_ingest import encoded
from collectors.okx.supplement_plan import supplement_plan
from tests.test_okx_dr2_release_handoff import DR2HandoffTests
from tools.okx_overnight import a1_s1_reuse as h


class S1ReuseTests(unittest.TestCase):
    def fixture(self):
        old,actual = DR2HandoffTests().fixture()
        actual['State']['ExitCode'] = 1
        terminal = old['out/terminal.json']
        terminal.update(status='DR2_STOP_RETAINED_NO_RETRY',result=None,
            failure=dict(type='TimeoutError',reason='DR2_SIGNAL_OR_HARD_GUARD',
                stage='AUTHENTIC_PREFIX_REUSE_THEN_FORWARD'))
        old['completion.json'].update(status=terminal['status'],worker_terminal=terminal)
        return {k:old[k] for k in h.RECEIPT_PINS},actual

    def call(self, values, actual):
        raw = {k:encoded(v) for k,v in values.items()}
        return h.qualified_predecessor(raw,actual,
            receipt_pins={k:h.prior.common.digest(v) for k,v in raw.items()})

    def test_partial_success_reuses_only_completed_projections_not_full_acceptance(self):
        v,a=self.fixture();before=copy.deepcopy(v)
        result=self.call(v,a)
        self.assertEqual(v,before)
        self.assertEqual(result['status'],'QUALIFIED_S1_PROJECTION_REUSE_NOT_FULL_ACCEPTANCE')
        for key in ('full_nonbook_accepted','consumer_released','journal_rescanned','output_copied'):
            self.assertFalse(result[key])
        self.assertEqual(result['retained_debits']['cpu_seconds'],
            v['completion.json']['final_cpu_seconds_charged'])
        self.assertEqual(result['retained_debits']['read_known_lower_bound'],
            v['completion.json']['retained_read_lower_bound']
                +v['completion.json']['final_read_bytes_charged'])
        self.assertEqual(result['retained_debits']['older_read_tail'],'UNKNOWN_NOT_REFUNDED')

    def test_production_requires_authentic_receipt_pins(self):
        v,a=self.fixture()
        with self.assertRaisesRegex(Exception,'AUTHENTIC_BOUNDED'):
            h.qualified_predecessor({k:encoded(x) for k,x in v.items()},a)

    def test_live_oom_other_id_or_restart_cannot_qualify(self):
        for key,value in (('Running',True),('OOMKilled',True),('ExitCode',0)):
            v,a=self.fixture();a['State'][key]=value
            with self.subTest(key=key),self.assertRaises(Exception):self.call(v,a)
        v,a=self.fixture();a['RestartCount']=1
        with self.assertRaises(Exception):self.call(v,a)

    def test_failure_before_all_six_or_nonterminal_costs_cannot_qualify(self):
        for stage in ('ALL248_SOURCE_HASHES','MATCHING_FIXTURES'):
            v,a=self.fixture();v['out/terminal.json']['failure']['stage']=stage
            with self.subTest(stage=stage),self.assertRaises(Exception):self.call(v,a)

    def test_readwrite_source_and_missing_matching_fixture_refused(self):
        v,a=self.fixture();next(m for m in a['Mounts'] if m['Destination']=='/s1')['RW']=True
        with self.assertRaises(Exception):self.call(v,a)
        v,a=self.fixture();v['out/fixtures.json']['skipped']=1
        with self.assertRaises(Exception):self.call(v,a)

    def snapshot(self):
        request=supplement_plan()['histories'][0]['request']
        v=dict(status='PRIVATE_FIXED_REVISION_SNAPSHOT_NOT_RELEASED',request=request,rows=43201,
            coverage_status='REQUESTED_MINUTES_COMPLETE',first_ms=request['start_ms'],
            last_ms=request['end_ms']-60000,max_observed_gap_ms=60000,
            known_time_basis='MODELED_HISTORICAL_TIME_NOT_OBSERVED_PUBLICATION',
            source_history_complete=False,consumer_released=False,permanent_updater=False,
            raw_deleted=0,selected_revision_watermark_sha256='c'*64,source_parts_audited=145,
            parts=[dict(rows=4096,bytes=4096,sha256='a'*64) for _ in range(10)]
                +[dict(rows=2241,bytes=4096,sha256='b'*64)])
        return v,request

    def test_exact_projection_descriptor_preserves_preroll_and_minute_coverage(self):
        v,r=self.snapshot()
        self.assertIsNone(h.descriptor(v,r))

    def test_changed_minutes_watermark_known_time_or_part_totals_refused(self):
        for field,value in (('rows',43200),('coverage_status','EXPLICIT_SOURCE_GAPS'),
                ('known_time_basis','OBSERVED_PUBLICATION'),('selected_revision_watermark_sha256','bad'),
                ('consumer_released',True),('last_ms',0)):
            v,r=self.snapshot();v[field]=value
            with self.subTest(field=field),self.assertRaises(Exception):h.descriptor(v,r)
        v,r=self.snapshot();v['parts'].pop()
        with self.assertRaises(Exception):h.descriptor(v,r)


if __name__ == '__main__':
    unittest.main()
