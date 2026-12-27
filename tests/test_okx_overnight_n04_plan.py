"""Tiny pure window/calendar fixtures; no HTTP, runtime state or codecs."""
import datetime as dt
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n04_plan as n


def ms(text):return int(dt.datetime.fromisoformat(text.replace('Z','+00:00')).timestamp()*1000)


class N04PlanTests(unittest.TestCase):
    def frontiers(self,end='2026-11-04T00:00:00Z'):
        return {n.group_id(group):ms(end) for group in n.ARCHIVE_SCOPE}

    def test_policy_is_exact_eth_nonbook_scope_not_commissioning(self):
        self.assertEqual(len(n.REST_SCOPE),11);self.assertEqual(len(n.ARCHIVE_SCOPE),8)
        self.assertEqual(len(n.policy_sha()),64)
        self.assertFalse(n.policy()['btc_only_expansion']);self.assertEqual(n.policy()['orderbook_downloads'],0)
        self.assertEqual(len(n.RELEASE_DATASETS),4)

    def test_rest_closed_lag_overlap_and_bounded_oldest_catchup(self):
        previous=ms('2026-11-04T00:00:00Z')
        report=n.rest_window('mark','ETH-USDT-SWAP',certified_end_ms=previous,
            retention_start_ms=ms('2026-10-05T00:00:00Z'),now_ms=ms('2026-11-05T00:01:59Z'))
        self.assertEqual(report['request']['start_ms'],previous-5*n.MINUTE)
        self.assertEqual(report['request']['end_ms'],ms('2026-11-04T23:59:00Z'))
        report=n.rest_window('bars','BETH-ETH',certified_end_ms=previous,
            retention_start_ms=previous,now_ms=previous+100*n.DAY)
        self.assertEqual(report['request']['end_ms']-report['request']['start_ms'],14*n.DAY)
        self.assertGreater(report['remaining_new_ms'],0)

    def test_no_new_closed_minute_does_not_reissue_overlap_work(self):
        result=n.rest_window('index','ETH-USD',certified_end_ms=600000,
            retention_start_ms=0,now_ms=720000)
        self.assertEqual(result['status'],'NO_CLOSED_NEW_WINDOW');self.assertIsNone(result['request'])

    def test_rates_do_not_fabricate_minute_continuity(self):
        for kind,identity in [('funding','ETH-USD-SWAP'),('borrow','ETH'),('borrow','USDT')]:
            report=n.rest_window(kind,identity,certified_end_ms=600000,retention_start_ms=0,now_ms=900000)
            self.assertEqual(report['continuity'],'EVENT_HISTORY_NOT_MINUTE_GRID')
            self.assertFalse(report['consumer_released'])

    def test_unsupported_btc_trades_book_unknown_or_bad_frontier_refused(self):
        for kind,identity in [('bars','BTC-USDT'),('trades','ETH-USDT'),('funding','BETH-ETH'),
            ('book','ETH-USDT'),('nitro','ETH-USDT_ETH-USDT-SWAP')]:
            with self.assertRaises(QualificationError):
                n.rest_window(kind,identity,certified_end_ms=600000,retention_start_ms=0,now_ms=900000)
        for previous in (True,600001,900001,1.0):
            with self.assertRaises(QualificationError):
                n.rest_window('index','ETH-USD',certified_end_ms=previous,retention_start_ms=0,now_ms=900000)

    def test_partial_boundary_day_not_skipped_and_exact8groups_planned(self):
        report=n.archive_next(self.frontiers(),now_ms=ms('2026-11-13T04:00:00Z'))
        self.assertEqual(report['status'],'DURABLE_ASSIGNMENT_REQUIRED_BEFORE_GET')
        self.assertEqual(len(report['tasks']),8)
        self.assertEqual(report['assignment']['bucket_ms'],ms('2026-11-03T16:00:00Z'))
        self.assertTrue(all(task['start_ms']==ms('2026-11-04T00:00:00Z')
            and task['end_ms']==ms('2026-11-04T16:00:00Z') for task in report['tasks']))
        self.assertTrue(all(item['params']['module'] in {'1','2'} and item['download_allowed'] is False
            for item in report['catalogue']))

    def test_source_open_day_pending_never_eof(self):
        now=ms('2026-11-04T12:00:00Z')
        report=n.archive_next(self.frontiers(),now_ms=now)
        self.assertEqual(report['status'],'SOURCE_DAY_NOT_CLOSED_PENDING_NOT_EOF')
        self.assertEqual(report['tasks'],[])

    def test_resume_skips_accepted_group_but_never_a_second_day(self):
        now=ms('2026-11-13T04:00:00Z');frontiers=self.frontiers()
        first=n.archive_next(frontiers,now_ms=now);assignment=first['assignment']
        end=assignment['bucket_ms']+n.DAY
        frontiers[next(iter(frontiers))]=end
        resumed=n.archive_next(frontiers,now_ms=now+1000,assignment=assignment)
        self.assertEqual(resumed['status'],'RESUME_SAME_ASSIGNMENT_NOT_NEW_DAY')
        self.assertEqual(len(resumed['tasks']),7)
        done=n.archive_next({key:end for key in frontiers},now_ms=now+2000,assignment=assignment)
        self.assertEqual(done['status'],'UTC_DAY_ARCHIVE_ASSIGNMENT_COMPLETE_NO_SECOND_DAY')
        self.assertEqual(done['tasks'],[])
        next_day=n.archive_next({key:end for key in frontiers},now_ms=now+n.DAY)
        self.assertEqual(next_day['assignment']['bucket_ms'],end)

    def test_missing_unknown_groups_backdated_assignment_or_frontier_jump_refused(self):
        now=ms('2026-11-13T04:00:00Z');frontiers=self.frontiers()
        for variant in ({},dict(frontiers,extra=ms('2026-11-04T00:00:00Z')),
            dict(frontiers,**{next(iter(frontiers)):ms('2026-11-07T00:00:00Z')})):
            with self.assertRaises(QualificationError):n.archive_next(variant,now_ms=now)
        assignment=n.archive_next(frontiers,now_ms=now)['assignment']
        with self.assertRaises(QualificationError):n.archive_next(frontiers,now_ms=now+n.DAY,assignment=assignment)
        with self.assertRaises(QualificationError):
            n.archive_next(frontiers,now_ms=now,assignment=dict(assignment,bucket_ms=assignment['bucket_ms']+n.DAY))


if __name__=='__main__':unittest.main()
