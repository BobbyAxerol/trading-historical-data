"""Planner fixtures only, not exchange/source/consumer qualification."""
from dataclasses import asdict
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.venue_bars import DAY,MINUTE
from loaders.okx_venue import OHLCV_ID,METRICS_ID,DAILY_ID
from tools.okx_overnight import f4rm_rotation as r,f4rm_bounded_plan as p
from tools.okx_overnight import f_finish_f4_cycle as cycle
from tools.okx_overnight import f4_production18_protocol as protocol

NOW=1795055400000


class BoundedPlan(unittest.TestCase):
    def records(self):
        rows=[]
        for dataset,kind,count in ((OHLCV_ID,'minute',5),(METRICS_ID,'open_interest',5),(DAILY_ID,'daily',531)):
            for n in range(count):
                rows.append(dict(dataset_id=dataset,kind=kind,instrument='ETH-'+str(n),
                    last_ms=(NOW//DAY-3)*DAY,expiry_ms=None))
        return rows

    def profiles(self):
        return [dict(kind=k,identity=i,start_ms=NOW-DAY,end_ms=NOW-10*MINUTE,
            last_event_ms=NOW-11*MINUTE,bar='1m',price_role='INDEX',
            series_kind='realized_funding',rate_role='borrow',native_rate_basis='native',
            product_scope='native',parts=[]) for k,i in sorted(p.CORE_SCOPE)]

    def test_venue_inventory_preserves531_and_four_feature_metrics_groups(self):
        tasks,lookup=p.venue_tasks(self.records(),now_ms=NOW)
        self.assertEqual(len(tasks),541)
        proposed=r.select(tasks,mode='venue',accepted=r.empty(),now_ms=NOW)
        selected=[lookup[k] for k in proposed['selected']]
        self.assertEqual(sum(d==DAILY_ID for d,_ in selected),16)
        self.assertEqual(sum(d==METRICS_ID for d,_ in selected),5)
        self.assertEqual(sum(d==OHLCV_ID for d,_ in selected),5)
        self.assertEqual(len(proposed['deferred']),515)

    def test_removed_or_expanded_scope_is_rejected(self):
        for rows in (self.records()[:-1],self.records()+[self.records()[0]]):
            with self.assertRaises(ValueError):p.venue_tasks(rows,now_ms=NOW)

    def test_daily_expiry_and_current_bucket_are_scheduling_only(self):
        records=self.records();records[-1]['expiry_ms']=records[-1]['last_ms']+DAY
        records[-2]['last_ms']=NOW//DAY*DAY
        tasks,_=p.venue_tasks(records,now_ms=NOW)
        self.assertFalse(tasks[-1]['can_extend']);self.assertFalse(tasks[-2]['can_extend'])

    def test_rest_owns_original_eight_roles_and_three_liquidity_tasks(self):
        tasks,lookup=p.core_tasks(self.profiles(),now_ms=NOW)
        self.assertEqual(len(tasks),11)
        proposed=r.select(tasks,mode='eth-rest',accepted=r.empty(),now_ms=NOW)
        self.assertEqual(len(proposed['selected']),7)
        self.assertEqual(len(proposed['deferred']),4)

    def test_failed_a1_and_btc_cannot_enter_core(self):
        for kind,identity in (('mark','ETH-USDT-SWAP'),('trades','BTC-USDT')):
            profiles=self.profiles();profiles[0].update(kind=kind,identity=identity)
            with self.assertRaises(ValueError):p.core_tasks(profiles,now_ms=NOW)

    def test_venue_does_not_physically_scan_core_or_liquidity(self):
        observed=[]
        def inputs(*args,**kwargs):
            observed.extend(kwargs['selected_series'])
            return dict(series_counts=cycle.VENUE_COUNTS,physical_sdk_tails=len(observed),native_plans=[])
        with patch.object(p.readiness,'release_manifest',return_value=({'six':{}},{})), \
                patch.object(p.readiness,'venue_inventory',return_value=self.records()), \
                patch.object(p.readiness,'venue_inputs',side_effect=inputs), \
                patch.object(p,'PublicHistory',side_effect=AssertionError('NO_REST_SDK_SCAN')):
            plan,proof,_,_=p.freeze('/fixture',now_ms=NOW,guard=lambda:None,
                charge=lambda *args:None,emit=lambda *args:None,manifest_sha256='a'*64,
                mode='venue',rotation_state=r.empty())
        self.assertEqual(len(observed),26);self.assertTrue(r.idle_plan(plan))
        self.assertEqual(proof['core_profiles'],[])
        self.assertFalse(proof['daily_membership_coverage_extended'])

    def test_rest_does_not_physically_scan_any_venue_series(self):
        class Public:
            def __init__(self,*args,**kwargs):pass
            def __enter__(self):return self
            def __exit__(self,*args):pass
        profiles=self.profiles();observed=[]
        def tails(public,*,selected_roles):
            observed.extend(selected_roles)
            return [dict(profile=v,may_extend_latest_interval=True,physical=['fixture'])
                for v in profiles if (v['kind'],v['identity']) in selected_roles]
        # Explicit source fixture: no provider, real-data acceptance or market.
        with patch.object(p.readiness,'release_manifest',return_value=({'six':{}},{})), \
                patch.object(p.readiness,'venue_inputs',side_effect=AssertionError('NO_VENUE_SCAN')), \
                patch.object(p,'PublicHistory',Public), \
                patch.object(Public,'core_profiles',return_value=(profiles,'a'*64),create=True), \
                patch.object(Public,'core_tails',side_effect=tails,create=True), \
                patch.object(cycle,'native_windows',return_value=((),[])), \
                patch.object(cycle,'core_request',return_value=None):
            plan,proof,_,_=p.freeze('/fixture',now_ms=NOW,guard=lambda:None,
                charge=lambda *args:None,emit=lambda *args:None,manifest_sha256='a'*64,
                mode='eth-rest',rotation_state=r.empty())
        self.assertEqual(len(observed),4);self.assertIsNone(proof['venues'])
        self.assertTrue(r.idle_plan(plan));self.assertEqual(len(proof['core_profiles']),4)

    def test_finite_full_six_plan_cannot_adopt_rotation_state(self):
        with self.assertRaisesRegex(ValueError,'NOT_ALLOWED_IN_FINITE'):
            cycle.freeze('/fixture',now_ms=NOW,guard=lambda:None,charge=lambda *args:None,
                emit=lambda value:None,rotation_state=r.empty())

    def test_selected_native_roles_only_are_physically_read(self):
        calls=[]
        def tail(public,kind,identity,bar=None):
            calls.append((kind,bar));return dict(last_observed_event_ms=NOW-6*MINUTE,physical=[])
        with patch.object(cycle.PublicHistory,'liquidity_tail',side_effect=tail):
            pages,proof=cycle.native_windows(object(),now_ms=NOW,selected_kinds={'candles_1m'})
        self.assertEqual(calls,[('nitro_candle','1m')]);self.assertEqual(len(proof),1)

    def test_cursor_registration_is_exact_and_archive_cannot_inject(self):
        value=dict(state=r.empty(),proposal_sha256='a'*64)
        self.assertIs(r.registered(value,mode='venue'),value)
        with self.assertRaises(ValueError):r.registered(value,mode='eth-archive')
        with self.assertRaises(ValueError):r.registered(dict(value,latest=True),mode='venue')

    def test_initial_protected_frontier_cannot_claim_prior_checked_tasks(self):
        cfg=dict(manifest_sha256='a'*64,commissioning_certificate_sha256='b'*64)
        chain=dict(schema=protocol.FRONTIER_SCHEMA,initial_manifest_sha256='a'*64,
            current_manifest_sha256='a'*64,previous_cycle=None,publication_sha256=None,
            settlement_sha256=None,certificate_sha256='b'*64,mode_rotation=r.empty())
        self.assertIs(protocol.checked_frontier(chain,cfg),chain)
        proposed=r.select([r.task('minute','ETH')],mode='venue',accepted=r.empty(),now_ms=NOW)
        chain['mode_rotation']=r.advance(r.empty(),proposed)
        with self.assertRaisesRegex(ValueError,'CANNOT_SKIP'):protocol.checked_frontier(chain,cfg)

    def test_idle_plan_rejects_hidden_work_or_unknown_fields(self):
        plan=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],core_windows=[],
            native_windows=[],catalogue=[],spreads=[])
        self.assertTrue(r.idle_plan(plan))
        for key,value in (('venue_windows',[{}]),('native_windows',[{}]),('extra',True)):
            self.assertFalse(r.idle_plan(dict(plan,**{key:value})))


if __name__=='__main__':unittest.main()
