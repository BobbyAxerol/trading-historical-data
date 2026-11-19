import copy
import unittest

from collectors.okx.venue_bars import DAY,MINUTE
from tools.okx_overnight import f4rm_rotation as m


class RotationTests(unittest.TestCase):
    def tasks(self,lane,count):return [m.task(lane,'instrument-'+str(i)) for i in range(count)]
    def select(self,tasks,accepted=None,now=2*DAY,mode='venue'):
        return m.select(tasks,mode=mode,accepted=accepted or m.empty(),now_ms=now)

    def test_mode_ownership_disjoint(self):
        for lane,(owner,_,_) in m.LANES.items():
            task=m.task(lane,'ETH')
            self.assertEqual(len(self.select([task],mode=owner)['selected']),1)
            with self.assertRaises(ValueError):self.select([task],mode='venue' if owner=='eth-rest' else 'eth-rest')

    def test_all_daily_scope_retained_and_bounded(self):
        tasks=self.tasks('daily',531);p=self.select(tasks)
        self.assertEqual(len(p['tasks']),531);self.assertEqual(len(p['selected']),16)
        self.assertEqual(len(p['deferred']),515)
        self.assertFalse(p['scope_removed']);self.assertFalse(p['coverage_complete'])

    def test_complete_rotation_does_not_starve(self):
        tasks=self.tasks('daily',531);accepted=m.empty();seen=set()
        for _ in range(34):
            p=self.select(tasks,accepted);seen.update(p['selected']);accepted=m.advance(accepted,p)
        self.assertEqual(len(seen),531);self.assertEqual(len(accepted['accepted']),531)
        self.assertEqual(self.select(tasks,accepted)['selected'],[])
        self.assertLessEqual(len(m.encoded(accepted)),m.MAX_STATE)

    def test_actual_venue_half_hour_calendar_has_selection_capacity_for531_daily_tasks(self):
        from tools.okx_overnight import n2_services
        self.assertEqual(n2_services.CALENDARS['venue'],'*-*-* *:00/30:00 UTC')
        self.assertEqual(m.VENUE_SERIES_LIMIT,26)
        self.assertEqual(m.VENUE_WINDOWS_LIMIT,41)  # Every metrics task owns FOUR features.
        tasks=self.tasks('daily',531);accepted=m.empty();seen=[]
        for slot in range(48):
            proposed=self.select(tasks,accepted,now=2*DAY+slot*30*MINUTE)
            seen.extend(proposed['selected']);accepted=m.advance(accepted,proposed)
        self.assertEqual(len(seen),531);self.assertEqual(len(set(seen)),531)
        self.assertLessEqual(m.LANES['daily'][1]*48,768)
        # This fixture models successful selection ONLY, not provider/CAS
        # completion, request budget, time-to-catch-up or daily health.

    def test_selection_does_not_mutate_or_advance_on_failure(self):
        tasks=self.tasks('daily',20);accepted=m.empty();before=copy.deepcopy(accepted)
        first=self.select(tasks,accepted);self.assertEqual(accepted,before)
        self.assertEqual(first,self.select(tasks,accepted))
        # No advance on capture-only, crash, failed quality/CAS/settlement.
        self.assertEqual(first['selected'],self.select(tasks,before)['selected'])

    def test_daily_not_rebuilt_every_fifteen_minutes(self):
        tasks=self.tasks('daily',1);a=m.empty();p=self.select(tasks,a);a=m.advance(a,p)
        self.assertEqual(self.select(tasks,a,now=2*DAY+15*MINUTE)['selected'],[])
        self.assertEqual(len(self.select(tasks,a,now=3*DAY)['selected']),1)

    def test_intraday_cadence_separate(self):
        tasks=self.tasks('minute',5)+self.tasks('metrics',5)
        p=self.select(tasks);a=m.advance(m.empty(),p)
        self.assertEqual(len(p['selected']),10)
        self.assertEqual(self.select(tasks,a,now=2*DAY+MINUTE)['selected'],[])
        self.assertEqual(len(self.select(tasks,a,now=2*DAY+15*MINUTE)['selected']),10)

    def test_original_core_and_liquidity_rotate_independently(self):
        tasks=self.tasks('core',8)+self.tasks('liquidity',3);a=m.empty()
        p=self.select(tasks,a,mode='eth-rest');self.assertEqual(len(p['selected']),7)
        a=m.advance(a,p);q=self.select(tasks,a,mode='eth-rest')
        self.assertEqual(len(q['selected']),4);self.assertFalse(set(q['selected'])&set(p['selected']))

    def test_expired_and_no_closed_bucket_are_visible_not_complete(self):
        t=m.task('daily','EXPIRED',can_extend=False);p=self.select([t])
        self.assertEqual(p['not_extendable'],[t['key']]);self.assertEqual(p['selected'],[])
        self.assertEqual(m.advance(m.empty(),p),m.empty())

    def test_same_task_cannot_be_duplicated(self):
        t=m.task('daily','ETH')
        with self.assertRaises(ValueError):self.select([t,t])

    def test_no_truncation_or_invented_proposal(self):
        p=self.select(self.tasks('daily',12));p['selected']=p['selected'][:1]
        with self.assertRaises(ValueError):m.advance(m.empty(),p)

    def test_wrong_before_pin_rejected(self):
        p=self.select(self.tasks('daily',1));p['before_sha256']='a'*64
        with self.assertRaises(ValueError):m.advance(m.empty(),p)

    def test_future_or_boolean_clocks_rejected(self):
        tasks=self.tasks('minute',1);a=m.advance(m.empty(),self.select(tasks))
        with self.assertRaises(ValueError):self.select(tasks,a,now=DAY)
        with self.assertRaises(ValueError):self.select(tasks,now=True)

    def test_archive_has_no_scope_or_publication(self):
        p=self.select([],mode='eth-archive')
        self.assertEqual(p['selected'],[]);self.assertFalse(p['coverage_complete'])
        with self.assertRaises(ValueError):self.select(self.tasks('minute',1),mode='eth-archive')

    def test_unknown_fields_and_oversized_state_rejected(self):
        a=m.empty();a['latest_manifest']='a'*64
        with self.assertRaises(ValueError):m.state(a)
        with self.assertRaises(ValueError):self.select(self.tasks('daily',601))


if __name__=='__main__':unittest.main()
