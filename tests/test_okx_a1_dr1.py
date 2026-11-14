import copy
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import a1_dr1 as d


class DR1Tests(unittest.TestCase):
    def actual(self):
        return dict(Id=d.OLD_CID, RestartCount=0, HostConfig=dict(NanoCpus=2000000000),
            State=dict(Running=False,Status='exited',ExitCode=137,OOMKilled=False,
                StartedAt='2026-11-14T06:50:52.066769839Z',FinishedAt='2026-11-14T08:57:01.778373693Z'))

    def test_lifetime_not_stale_progress_bounds_old_cpu(self):
        result=d.stopped_cpu_bound(self.actual())
        self.assertEqual(result['cpu_seconds'],15140)
        self.assertGreater(result['cpu_seconds'],10843.050663)
        self.assertFalse(result['measured_cpu'])

    def test_wrong_worker_profile_or_time_refused(self):
        for field,value in [('ExitCode',0),('Running',True),('OOMKilled',True),
                ('FinishedAt','2026-11-14T06:00:00Z')]:
            changed=self.actual();changed['State'][field]=value
            with self.subTest(field=field),self.assertRaises(QualificationError):d.stopped_cpu_bound(changed)
        changed=self.actual();changed['RestartCount']=1
        with self.assertRaises(QualificationError):d.stopped_cpu_bound(changed)

    def test_polling_measured_fit_and_refusal(self):
        result=d.polling_fit(31*3600,inspect_bytes=214000,host_bytes=1430000)
        self.assertLess(result['read_upper_bound'],8*d.GIB)
        self.assertEqual(result['worker_watchdog_seconds'],10)
        with self.assertRaisesRegex(QualificationError,'POLLING_DOES_NOT_FIT'):
            d.polling_fit(31*3600,inspect_bytes=2*d.MIB,host_bytes=8*d.MIB)

    def samples(self):
        groups={str(n):dict(rows=1000) for n in range(8)}
        samples={key:dict(rows=100,cpu_seconds=1,read_bytes=1000,temp_bytes=1000,output_bytes=1000) for key in groups}
        return samples,groups

    def test_full_sort_output_not_prorated_by_prefix(self):
        samples,groups=self.samples()
        args=dict(already_cpu=20000,already_reads=100000,allocated=dict(temp_bytes=6000,output_bytes=9000))
        small=d.remaining_fit(samples,groups,prefix_rows=100,**args)
        large=d.remaining_fit(samples,groups,prefix_rows=7999,**args)
        self.assertEqual(small['estimated_totals'],large['estimated_totals'])
        self.assertEqual(small['multiplier'],2)
        self.assertTrue(small['full_output_sort_scaled'])

    def test_any_overage_stops_without_acceptance(self):
        samples,groups=self.samples();samples['0']['cpu_seconds']=100000
        result=d.remaining_fit(samples,groups,prefix_rows=100,already_cpu=20000,already_reads=0,
            allocated=dict(temp_bytes=0,output_bytes=0))
        self.assertIn('cpu_seconds',result['blocking_resources'])
        self.assertEqual(result['status'],'STOP_DR1_REMAINING_FIT')
        self.assertFalse(result['source_accepted'])

    def test_ordered_prefix_only_discounts_ingest_not_full_sort(self):
        samples,groups=self.samples()
        artifacts=[]
        for key in groups:
            for n in range(31):artifacts.append(dict(group=key,rows=1000//31+(n<1000%31)))
            samples[key].update(ingest_cpu_seconds=.6,finalize_cpu_seconds=.4,
                ingest_read_bytes=600,finalize_read_bytes=400)
        args=dict(already_cpu=20000,already_reads=0,allocated=dict(temp_bytes=0,output_bytes=0),artifacts=artifacts)
        first=d.remaining_fit(samples,groups,prefix_rows=1,**args)
        last=d.remaining_fit(samples,groups,prefix_rows=7999,**args)
        self.assertGreater(first['estimated_totals']['cpu_seconds'],last['estimated_totals']['cpu_seconds'])
        self.assertTrue(last['full_output_sort_scaled'])
        self.assertEqual(sum(last['remaining_rows_by_group'].values()),1)

    def test_controller_has_no_network_build_or_retry_and_original_is_ro(self):
        from tools.okx_overnight.a1_dr1_control import command,mounts,bootstrap
        args=command('a'*64)
        self.assertIn('none',args);self.assertIn('never',args)
        self.assertEqual(args[args.index('--restart')+1],'no')
        self.assertEqual(args[args.index('--memory')+1],str(4*d.GIB))
        self.assertEqual([(dst,rw) for _,dst,rw in mounts() if dst=='/old'],[('/old',False)])
        self.assertIn('a1_dr1_worker',bootstrap('a'*64)[-1])

    def test_stale_progress_or_exit_zero_without_final_is_never_pass(self):
        actual=self.actual();actual['State'].update(ExitCode=0,Error='',Dead=False,Restarting=False,Paused=False)
        with self.assertRaises(QualificationError):d.terminal_gate(actual,None)
        with self.assertRaises(QualificationError):d.terminal_gate(actual,dict(status='RUNNING'))


if __name__=='__main__':unittest.main()
