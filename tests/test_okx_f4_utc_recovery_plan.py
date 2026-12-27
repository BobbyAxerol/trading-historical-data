"""Proposed budget arithmetic, not authority or operational qualification."""
import unittest
from tools.okx_overnight import f4_utc_recovery_plan as p


class RecoveryPlan(unittest.TestCase):
    def test_full_preparation_prices_every_start_and_preserves_clock(self):
        value=p.plan()
        self.assertEqual(value['full_posted_upper']['cpu_millis'],3650000)
        self.assertTrue(all(value['full_posted_upper'][k]<=p.PREP[k]
            for k in value['full_posted_upper']))
        self.assertEqual(value['hard_end_epoch'],1795935908)
        self.assertEqual(value['prep_end_epoch'],1795651200)
        self.assertEqual(value['actual_starts_still_required'],dict(native=2,matching=2,
            create=1,finite_market=2,natural_modes=3))
        self.assertFalse(value['old_costs_reset']);self.assertFalse(value['may_start_work'])
        self.assertFalse(value['may_install_authority'])

    def test_whole_price_adds_every_mode_prep_and_finalization_without_netting(self):
        base={k:1 for k in p.PREP};modes={k:dict(base)
            for k in ('venue','eth-rest','eth-archive')}
        value=p.whole_remaining(finite_price=base,modes=modes,finalization=base)
        self.assertEqual(value,{k:p.PREP[k]+5 for k in p.PREP})
        del modes['eth-archive']
        with self.assertRaises(Exception):p.whole_remaining(finite_price=base,
            modes=modes,finalization=base)

    def test_financial_addition_does_not_increase_day_or_start_caps(self):
        self.assertEqual(p.START_CAPS,dict(native=27,matching=22,create=10,containers=62))
        self.assertEqual(p.PREP['requests'],20)
        self.assertEqual(p.FINITE_COMPONENT['requests'],2700)
        self.assertEqual(p.FINITE_COMPONENT['cpu_millis'],5300000)

    def test_result_is_detached_from_proposal_constants(self):
        value=p.plan();value['prep_cap']['requests']=0
        value['actions']['native120']['cpu_millis']=0
        self.assertEqual(p.PREP['requests'],20)
        self.assertEqual(p.ACTIONS['native120']['cpu_millis'],315000)

    def test_complete_quote_keeps_old_prep_instead_of_comparing_fresh_subset(self):
        base={k:1 for k in p.PREP};old={k:17 for k in p.PREP}
        value=p.complete_quote(retained_prep=old,finite_price=base,
            modes={k:dict(base) for k in ('venue','eth-rest','eth-archive')},finalization=base)
        self.assertEqual(value['full_preserved_quote'],{k:p.PREP[k]+22 for k in p.PREP})
        self.assertEqual(value['additional'],{k:p.PREP[k]+5 for k in p.PREP})
        self.assertEqual(value['old_prep_retained'],old)

    def test_global_network_caps_are_not_increased_by_the_new_renewal_allocation(self):
        from tools.okx_overnight import f4replacement as parent
        value=p.proposed_caps(parent)
        self.assertEqual(value['finite']['requests'],parent.FINITE_CAPS['requests'])
        self.assertEqual(value['whole']['requests'],parent.WHOLE_CAPS['requests'])
        self.assertEqual(value['inclusive']['requests'],parent.INCLUSIVE['requests'])
        self.assertEqual(value['new_inclusive']['requests'],3200)
        self.assertEqual(value['cumulative']['requests'],3311)
        self.assertEqual(value['composite_prep']['requests'],80)
        self.assertEqual(value['composite_prep']['cpu_millis'],31800000)


if __name__=='__main__':unittest.main()
