"""Generated, bounded fixtures; never inspect the real project ledgers."""
from contextlib import contextmanager
import hashlib
import os
import resource
import sqlite3
import unittest
from unittest.mock import patch
from tools import f4_dated_day_policy_20261126 as terms
from tools.okx_overnight import f4dated_authority as a, f4dated_handoff as h, f4r_context as c
from tools.okx_overnight.f4r_authority import immutable_record


def read_receipt():
    bridge = a.read_pin
    return dict(schema='HMD_F4_DATED_READ_RECONCILIATION_V1',
        financial_manifest_sha256=bridge.OLD, read_manifest_sha256=bridge.READ,
        report=dict(source_audit_sha256=bridge.AUDIT, source_audit_status='pass',
            verified_ms=terms.START_MS, work_started=False,
            diff=dict(schema='HMD_F4FULL_EXACT_METADATA_DIFF_V1', old_sha256=bridge.OLD,
                new_sha256=bridge.READ, changed_paths=[['datasets',5,'audit_sha256'],['updated_at']],
                six_entries_sha256='7'*64, initial_approved_transition=False,
                full_json_compared=True, canonical_manifest_written=False)),
        canonical_manifest_written=False, financial_reservations_updated=False,
        native_starts=0, provider_requests=0)


def fixture_body():
    return dict(a.expected(), parent_sha256='1'*64, host_authority_sha256='2'*64,
        source_commit='a'*40, source_sha256='3'*64, retained_sha256='4'*64,
        financial_row_sha256='5'*64,
        read_reconciliation_sha256=hashlib.sha256(a.f.encoded(read_receipt())).hexdigest())


class DatedAuthorityTests(unittest.TestCase):
    def test_exact_card_and_new_prep(self):
        self.assertEqual(a.validate(fixture_body()), fixture_body())
        self.assertEqual(a.PREP, dict(cpu_millis=3600000, read_bytes=64*1024**3,
            output_bytes=2*1024**3, requests=0, response_bytes=0))

    def test_changed_terms_and_bool_are_rejected(self):
        for key, value in [('first_epoch', 0), ('native_numbers', [124,126]),
                           ('new_financial_workers', False), ('old_costs_reset', True)]:
            body=fixture_body();body[key]=value
            with self.assertRaises(Exception):a.validate(body)

    def test_exact_context_and_new_paths(self):
        with patch.dict(os.environ,{c.KEY:c.DATED_NAME}):
            ctx=c.context()
            self.assertIs(c.authority_module(c.DATED_NAME),a)
            self.assertEqual(ctx['native_pair'],('native-124-2g','native-125-1g'))
            self.assertEqual(ctx['stage_name'],'f4-stage-10')
            self.assertIn('f4-stage-10',c.live_stage_names())
            self.assertIn(c.DATED_NAME,c.prefix())

    def test_old_context_has_no_source_alias(self):
        with patch.dict(os.environ,{c.KEY:c.PREFREEZE_NAME}):
            self.assertEqual(a.financial_source(None,token=terms.WORKER,executable_sha256='a'*64),'a'*64)
            self.assertEqual(c.context()['native_pair'],('native-122-2g','native-123-1g'))

    def test_shared_caps_absent_is_not_self_activation(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.DATED_NAME}):
            self.assertEqual(a.shared_caps(db,now_ms=terms.START_MS,base=terms.ORDINARY,complete=False),terms.ORDINARY)

    def test_shared_caps_exact_utc_window_and_reversion(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.DATED_NAME}):
            immutable_record(db,a.TABLE,fixture_body())
            immutable_record(db,a.read_pin.TABLE,read_receipt())
            for now,complete,want in ((terms.START_MS,False,terms.EXCEPTION),
                (terms.END_MS-1,False,terms.EXCEPTION),(terms.END_MS,False,terms.ORDINARY),
                (terms.START_MS,True,terms.ORDINARY)):
                self.assertEqual(a.shared_caps(db,now_ms=now,base=terms.ORDINARY,complete=complete),want)

    def test_immutable_authority_no_update(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db:
            immutable_record(db,a.TABLE,fixture_body())
            for statement in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET body='{}'"):
                with self.assertRaises(sqlite3.IntegrityError):db.execute(statement)

    def test_read_pin_does_not_rebind_financial_terms(self):
        body=fixture_body()
        self.assertEqual(a.MANIFEST,a.read_pin.READ)
        self.assertEqual(body['manifest_sha256'],terms.MANIFEST)
        self.assertEqual(body['read_manifest_sha256'],a.read_pin.READ)
        self.assertNotEqual(body['manifest_sha256'],body['read_manifest_sha256'])
        self.assertEqual(body['retained_preflight_cpu_millis'],100000)

    def test_shared_caps_require_read_witness(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.DATED_NAME}):
            immutable_record(db,a.TABLE,fixture_body())
            with self.assertRaises(Exception):
                a.shared_caps(db,now_ms=terms.START_MS,base=terms.ORDINARY,complete=False)

    def test_source_join_requires_exact_one_new_zip(self):
        body=fixture_body();pin=hashlib.sha256(a.f.encoded(body)).hexdigest()
        join=dict(schema='HMD_F4_DATED_EXECUTABLE_JOIN_V1',authority_sha256=pin,
            finite_worker_token=terms.WORKER,financial_source_zip_sha256=terms.ORIGINAL_ZIP,
            financial_row_sha256=body['financial_row_sha256'],executable_source_zip_sha256='a'*64)
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.DATED_NAME}),\
                patch.object(a,'authority',return_value=(body,pin)):
            immutable_record(db,a.JOIN_TABLE,join)
            self.assertEqual(a.financial_source(db,token=terms.WORKER,executable_sha256='a'*64),terms.ORIGINAL_ZIP)
            for token,source in ((terms.WORKER,'b'*64),('c'*64,'a'*64)):
                with self.assertRaises(Exception):a.financial_source(db,token=token,executable_sha256=source)

    def test_full_action_bounds_inside_new_prep(self):
        actions=a.plan()['actions']
        for key in ('cpu_millis','read_bytes','output_bytes'):
            self.assertLessEqual(sum(v[key] for v in actions.values()),a.PREP[key])

    def test_fixed_clock_not_launch_relative(self):
        a.clock(a.PREP_END-8401,initial=True)
        for stamp,initial in ((a.PREP_END,False),(a.PREP_END-8400,True)):
            with self.assertRaises(Exception):a.clock(stamp,initial=initial)


class DatedHandoffTests(unittest.TestCase):
    def test_waiter_keeps_soft_stop_and_inheritable_chain_hard_ceiling(self):
        self.assertEqual(h.waiter_limits(resource.RLIM_INFINITY),(29,6000))
        self.assertEqual(h.waiter_limits(6000),(29,6000))

    def test_low_inherited_hard_is_explicit_refusal(self):
        for cap in (30,630,True):
            with self.assertRaises(ValueError):h.waiter_limits(cap)

    def test_only_actual_bounded_waiter_may_handoff(self):
        self.assertEqual(h.handoff_limits(waiter_cpu_seconds=.55,current_hard=6000),(6000,6000))
        for used,hard in ((30,6000),(-1,6000),(.1,30),(True,6000)):
            with self.assertRaises(ValueError):h.handoff_limits(waiter_cpu_seconds=used,current_hard=hard)


if __name__=='__main__':unittest.main()
