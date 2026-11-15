"""Generated full-period protocol callbacks, never market/native/user proof."""
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f3_native as p


def reference():
    return dict(rows=53282,reference_snapshot_sha256=p.CORE,book_snapshot_sha256=p.BOOK,
        intervals=[{},{}],negative_coverage_probes=[{},{},{}],continuous_between_intervals=False,
        book_coverage_proven=False,consumer_released=False)


def period():
    reports=[]
    for at in range(p.START,p.END,p.DAY):
        reports.append(dict(start_ms=at,end_ms=at+p.DAY,reference_minutes=1440,
            reference_snapshot_id=p.CORE,book_snapshot_id=p.BOOK,cross_day_presence_oracle=True,
            book_payload_route_used=False,member_days_in_current_partition=797,
            reader_comparisons=[dict(as_of_ms=at+n*p.MINUTE) for n in (0,480,720,1439)]))
    return dict(status='FULL30_NATIVE_WINDOWS_AND120_READER_VIEWS_CHECKED_NOT_H07_COMPLETION',
        start_ms=p.START,end_ms=p.END,days=30,reference_minutes=43200,actual_reader_views=120,
        member_days=23910,reference_snapshot_id=p.CORE,book_snapshot_id=p.BOOK,
        cross_day_presence_oracle=True,book_payload_route_used=False,
        full_h07_accepted=False,consumer_released=False,day_reports=reports)


def held(day):
    start=day+12*3600000;end=min(day+26*3600000,p.END);days=(end-1)//p.DAY-start//p.DAY+1
    names=['ETH-USD-261127-100-C','ETH-USD-261127-300-P']
    report=dict(day_ms=day,start_ms=start,end_ms=end,instruments=names,full_h07_accepted=False,
        proofs=[dict(instrument=name,start_ms=start,end_ms=end,source_days=days,
            entry_eligible=i==0,held_pin=True,forced_close=False,payload_rehashed=False)
            for i,name in enumerate(names)],
        independent_inventory=[dict(instrument=name,source_days=days,bootstrap_preroll_days=0,
            forced_close=False,payload_rehashed=False) for name in names])
    if day==p.START:
        report['payload_requests']=[dict(instrument=name,start_ms=p.START+1000,end_ms=p.START+1001)
            for name in names]+[dict(instrument=names[1],start_ms=p.MIDNIGHT-1,end_ms=p.MIDNIGHT+1)]
    return report


def midnight():
    return dict(instrument=p.MIDNIGHT_ID,start_ms=p.MIDNIGHT,end_ms=p.MIDNIGHT+p.MINUTE,
        source_days=1,bootstrap_preroll_days=1,independent_bootstrap_preroll_days=1,
        entry_eligible=False,held_pin=True,forced_close=False,payload_rehashed=False)


def replay(case):
    return dict(case,rows=2,cursor_exact=True,cursor_query_mismatch_rejected=True,
        observed_bbo_matches=True,bounded_batch_bytes=65536,quantity_unit='CONTRACTS',
        price_ccy='ETH',economic_conversion=False,venue_sequence_continuity=False,
        source_time_semantics='ARCHIVE_PUSH_TIME')


class NativePipelineTests(unittest.TestCase):
    def call(self,**changed):
        args=dict(reference=reference,period=period,held=held,midnight=midnight,replay=replay,
            guard=lambda:None,emit=lambda report:None);args.update(changed)
        return p.suite(**args)

    def test_full30_all_reference_grids_sixty_held_proofs_and_crossday_payload(self):
        emitted=[];result=self.call(emit=emitted.append)
        self.assertEqual(len(emitted),30);self.assertEqual(result['held_pairs'],30)
        self.assertEqual(len(result['payload']),3)
        self.assertEqual(result['held'][-1]['proofs'][0]['source_days'],1)
        for key in ('actual_kernel_attested','actual_two_user_gate','full_h07_accepted',
                'continuous_executable_quotes_proven','consumer_released'):
            self.assertFalse(result[key])

    def test_reference_cannot_hide_gap_rows_or_claim_book_coverage(self):
        for change in (dict(rows=53281),dict(book_coverage_proven=True),
                dict(continuous_between_intervals=True),dict(negative_coverage_probes=[]),
                dict(reference_snapshot_sha256='0'*64)):
            with self.subTest(change=change),self.assertRaises(QualificationError):
                self.call(reference=lambda:dict(reference(),**change))

    def test_period_cannot_drop_reorder_or_misattribute_one_day(self):
        for mode in ('drop','reorder','pin','minute','view','member_total'):
            def bad():
                value=period()
                if mode=='drop':value['day_reports'].pop()
                elif mode=='reorder':value['day_reports'].reverse()
                elif mode=='pin':value['day_reports'][0]['book_snapshot_id']='0'*64
                elif mode=='minute':value['day_reports'][0]['reference_minutes']=1439
                elif mode=='view':value['day_reports'][0]['reader_comparisons'][0]['as_of_ms']+=1
                else:value['day_reports'][0]['member_days_in_current_partition']-=1
                return value
            with self.subTest(mode=mode),self.assertRaises(QualificationError):self.call(period=bad)

    def test_held_band_exit_and_missing_source_never_force_close_or_invent_freshness(self):
        for field,value in (('entry_eligible',True),('held_pin',False),('forced_close',True),
                ('source_days',0),('payload_rehashed',True)):
            def bad(day):
                result=held(day);result['proofs'][1][field]=value;return result
            with self.subTest(field=field),self.assertRaises(QualificationError):self.call(held=bad)

    def test_independent_oracle_disagreement_is_not_a_reader_pass(self):
        def bad(day):
            value=held(day);value['independent_inventory'][0]['source_days']=3;return value
        with self.assertRaisesRegex(QualificationError,'BOOTSTRAP_FRESHNESS'):self.call(held=bad)

    def test_midnight_requires_the_independent_actual_past_day_seed(self):
        for change in (dict(bootstrap_preroll_days=0),dict(independent_bootstrap_preroll_days=0),
                dict(start_ms=p.MIDNIGHT+1),dict(entry_eligible=True),dict(held_pin=False)):
            with self.subTest(change=change),self.assertRaises(QualificationError):
                self.call(midnight=lambda:dict(midnight(),**change))

    def test_unbounded_payload_or_wrong_cursor_native_unit_or_observed_quote_refuses(self):
        for change in (dict(rows=65),dict(cursor_exact=False),dict(observed_bbo_matches=False),
                dict(quantity_unit='ETH'),dict(price_ccy='USD'),dict(economic_conversion=True),
                dict(venue_sequence_continuity=True)):
            with self.subTest(change=change),self.assertRaises(QualificationError):
                self.call(replay=lambda case:dict(replay(case),**change))

    def test_guard_or_emit_failure_stops_before_another_held_day(self):
        seen=[]
        def capture(day):seen.append(day);return held(day)
        def stop(_):raise TimeoutError('APPROVED_BUDGET_STOP')
        with self.assertRaisesRegex(TimeoutError,'APPROVED_BUDGET_STOP'):self.call(held=capture,emit=stop)
        self.assertEqual(seen,[p.START])


if __name__=='__main__':unittest.main()
