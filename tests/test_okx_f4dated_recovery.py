"""Generated append-only correction fixtures; no real ledgers or containers."""
import hashlib
import os
import sqlite3
import unittest
from unittest.mock import patch
from tests.test_okx_f4dated_authority import fixture_body,read_receipt
from tools.okx_overnight import f4dated_recovery as a,f4r_context as c
from tools.okx_overnight.f4r_authority import immutable_record


def body():
    old=fixture_body()
    return dict(a.expected(),**{k:old[k] for k in ('parent_sha256','host_authority_sha256',
        'financial_row_sha256','read_reconciliation_sha256')},source_commit='a'*40,
        source_sha256='b'*64,retained_sha256='c'*64)


class Recovery(unittest.TestCase):
    def test_separate_paths_native_pair_and_unchanged_financial_clock_caps(self):
        for name,numbers in ((c.DATED_NAME,(124,125)),(c.DATED_RECOVERY_NAME,(126,127))):
            with self.subTest(name=name),patch.dict(os.environ,{c.KEY:name}):
                ctx=c.context()
                self.assertEqual(ctx['stage_name'],'f4-stage-10')
                self.assertEqual(ctx['native_pair'],tuple('native-%d-%dg'%(n,2-i) for i,n in enumerate(numbers)))
                self.assertEqual(ctx['token'],a.parent.TOKEN)
                self.assertEqual(ctx['worker_token'],a.parent.WORKER_TOKEN)
                self.assertEqual(ctx['first'],a.parent.FIRST)
                self.assertEqual(ctx['deadline'],a.parent.DEADLINE)
                self.assertIn(c.context()['stage_name'],c.live_stage_names())
        self.assertNotEqual(a.ROOT_NAME,a.parent.ROOT_NAME)
        for field in ('PREP','PRICING_PREP','CAPS','FINITE_CAPS','STAGE_CAP','WHOLE_CAPS','DATED_CAPS'):
            self.assertEqual(getattr(a,field),getattr(a.parent,field))

    def test_exact_card_rejects_old_numbers_new_hold_clock_and_bool(self):
        a.validate(body())
        for key,value in (('native_numbers',[124,125]),('new_prep_reservations',1),
            ('unused125_barred',1),('prep_end_epoch',a.PREP_END+1),('deadline_epoch',a.DEADLINE+1)):
            wrong=body();wrong[key]=value
            with self.subTest(key=key),self.assertRaises(Exception):a.validate(wrong)

    def test_full_posted_old_and_new_costs_fit_without_refund(self):
        value=a.whole_plan()
        self.assertEqual(value['cpu_millis'],3565000)
        self.assertEqual(value['read_bytes'],int(55.5*1024**3))
        self.assertEqual(value['output_bytes'],1536*1024**2)
        for key in ('cpu_millis','read_bytes','output_bytes'):self.assertLessEqual(value[key],a.PREP[key])
        self.assertEqual(sum(v['cpu_millis'] for v in a.plan()['actions'].values()),2320000)
        self.assertFalse(a.permits_extra_hold(None))

    def test_install_preserves_all_existing_rows_and_old_authority(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}),\
                patch.object(a.parent,'pending',return_value=(fixture_body(),a.OLD_AUTHORITY)):
            db.execute('CREATE TABLE reservations(token,state,source)')
            db.execute("INSERT INTO reservations VALUES('unchanged','PENDING','old')")
            before=db.execute('SELECT * FROM reservations').fetchall()
            receipt=a.install(db,source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64,
                now_ms=(a.PREP_END-8401)*1000)
            self.assertEqual(receipt['authority'],body())
            self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
            with self.assertRaises(Exception):a.install(db,source_commit='a'*40,source_sha256='b'*64,
                retained_sha256='c'*64,now_ms=(a.PREP_END-8401)*1000)
            for statement in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='changed'"):
                with self.assertRaises(sqlite3.IntegrityError):db.execute(statement)

    def test_ancestor_mismatch_never_authenticates_correction(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}):
            immutable_record(db,a.TABLE,body())
            with patch.object(a.parent,'authority',return_value=(fixture_body(),'d'*64)),self.assertRaises(Exception):
                a.authority(db)
            with patch.object(a.parent,'authority',return_value=(fixture_body(),a.OLD_AUTHORITY)):
                self.assertEqual(a.authority(db)[0],body())

    def test_shared_exception_needs_both_immutable_authorities(self):
        terms=a.parent.terms
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}):
            self.assertEqual(a.shared_caps(db,now_ms=terms.START_MS,base=terms.ORDINARY,complete=False),terms.ORDINARY)
            immutable_record(db,a.TABLE,body())
            with self.assertRaises(Exception):a.shared_caps(db,now_ms=terms.START_MS,base=terms.ORDINARY,complete=False)
            # An old row may be read but cannot be replaced with a forged parent.
            immutable_record(db,a.parent.TABLE,fixture_body())
            with self.assertRaises(Exception):a.shared_caps(db,now_ms=terms.START_MS,base=terms.ORDINARY,complete=False)

    def test_context_financial_source_dispatch_never_aliases_an_unqualified_zip(self):
        with patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}),\
                patch.object(a,'financial_source',return_value=a.parent.terms.ORIGINAL_ZIP) as checked:
            self.assertEqual(a.parent.financial_source(None,token=a.WORKER_TOKEN,executable_sha256='e'*64),
                a.parent.terms.ORIGINAL_ZIP)
            checked.assert_called_once_with(None,token=a.WORKER_TOKEN,executable_sha256='e'*64)

    def test_bootstrap_deadline_uses_exact_authenticated_existing_parent(self):
        from tools.okx_overnight import f_finish_budget as f
        with patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}),patch.object(a,'exists',return_value=False),\
                patch.object(a.parent,'exists',return_value=True),\
                patch.object(a.parent,'authority',return_value=(fixture_body(),a.OLD_AUTHORITY)) as auth,\
                patch.object(a.parent,'authenticated_deadline',return_value=a.DEADLINE) as deadline:
            self.assertEqual(f.effective_deadline(None),a.DEADLINE)
            auth.assert_called_once_with(None);deadline.assert_called_once_with(None)

    def test_bootstrap_does_not_accept_missing_or_changed_parent(self):
        from tools.okx_overnight import f_finish_budget as f,f4commission_authority as commission
        with patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}),patch.object(a,'exists',return_value=False),\
                patch.object(a.parent,'exists',return_value=True),\
                patch.object(a.parent,'authority',return_value=(fixture_body(),'d'*64)),\
                patch.object(a.parent,'authenticated_deadline') as deadline:
            with self.assertRaises(f.Refused):f.effective_deadline(None)
            deadline.assert_not_called()
        with patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}),patch.object(a,'exists',return_value=False),\
                patch.object(a.parent,'exists',return_value=False),patch.object(commission,'exists',return_value=False):
            self.assertEqual(f.effective_deadline(None),f.DEADLINE)

    def test_registered_correction_cannot_fall_back_to_parent(self):
        from tools.okx_overnight import f_finish_budget as f
        with patch.dict(os.environ,{c.KEY:c.DATED_RECOVERY_NAME}),patch.object(a,'exists',return_value=True),\
                patch.object(a,'authenticated_deadline',side_effect=ValueError('changed witness')),\
                patch.object(a.parent,'authority') as parent:
            with self.assertRaisesRegex(ValueError,'changed witness'):f.effective_deadline(None)
            parent.assert_not_called()

    def test_bootstrap_route_leaves_old_context_selection_unchanged(self):
        from tools.okx_overnight import f_finish_budget as f
        for ctx,authority in ((c.DATED_NAME,a.parent),(c.PREFREEZE_NAME,a.parent.parent)):
            with self.subTest(ctx=ctx),patch.dict(os.environ,{c.KEY:ctx}),\
                    patch.object(authority,'exists',return_value=True),\
                    patch.object(authority,'authenticated_deadline',return_value=123) as deadline:
                self.assertEqual(f.effective_deadline(None),123)
                deadline.assert_called_once_with(None)


if __name__=='__main__':unittest.main()
