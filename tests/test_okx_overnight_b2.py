"""Offline B2 scope/cost/pilot/EOF-checkpoint regression, no real launch."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.nonbook_deadline import effective_deadline
from collectors.okx.nonbook_t1 import INVENTORY
from tools.okx_overnight import b2_authority as b,b2_control as c
from tools.okx_overnight.b2_worker import Pilot
from tools.okx_overnight.n01_batch import RAW184_SHA
from tests.test_okx_overnight_n01_batch import BatchResumeTests


class B2Tests(unittest.TestCase):
    def setUp(self):
        self.now=1794585600;self.amended=b.amendment(self.now)

    def validate(self,doc):
        return effective_deadline(1794468479.2531164,doc,packet_sha256=b.ORIGINAL,
            inventory_sha256=INVENTORY,now=self.now)

    def test_distinct_amendment_preserves_old_costs_and_downstream_clock(self):
        for value in [b.PROPOSAL,b.MANIFEST,b.IDENTITY_SHA,b.ORIGINAL,*b.B1_PINS.values(),*b.T1_PINS.values()]:
            self.assertRegex(value,r'^[0-9a-f]{64}$')
        self.assertEqual(self.validate(self.amended),self.now+14400)
        self.assertEqual(self.amended['prior_cpu_seconds_charged'],33400)
        self.assertEqual(self.amended['prior_read_bytes_charged'],65*b.GIB)
        self.assertEqual(self.amended['total_read_bytes'],128*b.GIB)
        self.assertFalse(self.amended['extends_other_n_phases'])
        for field,value in [('total_read_bytes',129*b.GIB),('total_get',601),('total_cpu_seconds',60001),
            ('prior_cpu_seconds_charged',33399),('prior_read_bytes_charged',64*b.GIB),
            ('pilot_wall_seconds',1801),('max_starts',2),('extends_other_n_phases',True),
            ('proposal_sha256','0'*64),('deadline_epoch',b.LATEST+1)]:
            with self.subTest(field=field),self.assertRaises(QualificationError):
                self.validate(dict(self.amended,**{field:value}))

    def test_hard_clock_and_actual_total_caps(self):
        self.assertEqual(b.amendment(b.LATEST-900)['deadline_epoch'],b.LATEST)
        with self.assertRaises(QualificationError):b.amendment(b.LATEST-899)
        facts=dict(now=self.now,amended=self.amended,cpu=33400,reads=65*b.GIB,output=b.OUTPUT_DEBIT)
        b.fence(**facts)
        for key,value in [('cpu',59940),('reads',128*b.GIB),('output',48*b.GIB),('reads',float('nan'))]:
            with self.subTest(key=key),self.assertRaises(QualificationError):b.fence(**dict(facts,**{key:value}))

    def test_pilot_caps_are_included_not_another_budget(self):
        before=dict(wall=1,cpu=33400,reads=80*b.GIB,output=b.OUTPUT_DEBIT)
        after={k:v+1 for k,v in before.items()};b.pilot_fence(before,after)
        for key,value in [('wall',1800),('cpu',1800),('reads',8*b.GIB),('output',4*b.GIB),('reads',-1)]:
            with self.subTest(key=key),self.assertRaises(QualificationError):
                b.pilot_fence(before,dict(after,**{key:before[key]+value}))

    def helper(self):
        helper=BatchResumeTests();helper.setUp();self.addCleanup(helper.doCleanups);return helper

    def test_failed_pilot_cannot_commit184_or_get185(self):
        helper=self.helper();events=[]
        def gate(*args):events.append('gate');raise QualificationError('PILOT_REFUSED')
        with self.assertRaisesRegex(QualificationError,'PILOT_REFUSED'):
            helper.run_resume(generation='n01-b2',ledger_commit_mode='archive_eof',
                before_pilot=lambda:events.append('begin'),pilot_gate=gate)
        self.assertEqual(events,['begin','gate']);self.assertEqual(helper.calls,[('recover',helper.keys[183])])
        self.assertEqual(len(json.loads((helper.root/'n01-b2-checkpoint.json').read_bytes())['files']),183)
        self.assertTrue((helper.root/'numeric-n01-b2'/helper.keys[183]/'candidate.json').is_file())
        self.assertFalse((helper.root/'n01-b1-checkpoint.json').exists())

    def test_passed_pilot_precedes184_checkpoint_and_conditional64(self):
        helper=self.helper();modes=[];encoder=helper.encoder
        def encode(*args,**kwargs):modes.append(kwargs['ledger_commit_mode']);return encoder(*args,**kwargs)
        helper.encoder=encode
        def gate(*args):
            self.assertEqual(len(json.loads((helper.root/'n01-b2-checkpoint.json').read_bytes())['files']),183)
            self.assertEqual(len(helper.calls),1)
        refs=helper.run_resume(generation='n01-b2',ledger_commit_mode='archive_eof',before_pilot=lambda:None,pilot_gate=gate)
        self.assertEqual(len(refs),248);self.assertEqual(modes,['archive_eof']*65)
        with self.assertRaises(QualificationError):
            helper.run_resume(generation='n01-b2',ledger_commit_mode='archive_eof',before_pilot=lambda:None,pilot_gate=gate)

    def test_incomplete_b2_mode_rejected_before_destination(self):
        helper=self.helper()
        with self.assertRaisesRegex(QualificationError,'EXPLICIT_GENERATION_MODE'):
            helper.run_resume(generation='n01-b2')
        self.assertFalse((helper.root/'numeric-n01-b2').exists())

    def test_pilot_actual_io_and_source_proof_are_mandatory(self):
        helper=self.helper()
        for f in helper.plan['files']:f['estimated_size_mb']='0.1'
        with tempfile.TemporaryDirectory() as tmp:
            run=Path(tmp);candidate=run/'candidate';candidate.mkdir();(candidate/'candidate.json').write_text('{}')
            before=dict(cpu=33400,reads=80*b.GIB,output=b.OUTPUT_DEBIT,wall=1,now=self.now,rchar=100,peak_rss_kib=100)
            after=dict(cpu=33410,reads=80*b.GIB+1024**3,output=b.OUTPUT_DEBIT+64*1024**2,
                wall=11,now=self.now+10,rchar=1024**3,peak_rss_kib=200)
            current=[before]
            def metrics(**kwargs):return current[0]
            class Ledger:
                def summary(self):return dict(http_attempts=192,response_charged_bytes=687610927)
            report=dict(raw_sha256=RAW184_SHA,raw_bytes=50190210,expanded_bytes=528771268,
                source_rows=100,selected_rows=100,all_source_rows_validated=True,members=[dict(crc_eof_checked=True)],
                ledger_commit_mode='archive_eof',ledger_cache_kib=524288,ledger_eof_commits=1,
                durable_part_commits=0,private_ledger_bytes=40*1024**2,conflicting_revision_rows=0)
            pilot=Pilot(metrics=metrics,plan=helper.plan,amended=self.amended,run=run)
            pilot.begin();current[0]=after
            bad=dict(report,ledger_commit_mode='part')
            with self.assertRaisesRegex(QualificationError,'FULL184_PROOF'):
                pilot.finish(bad,helper.plan['files'][183],candidate,Ledger())
            current[0]=dict(after,rchar=8*report['expanded_bytes']+256*1024**2+101)
            with self.assertRaisesRegex(QualificationError,'IO_AMPLIFICATION'):
                pilot.finish(report,helper.plan['files'][183],candidate,Ledger())
            current[0]=after;pilot.finish(report,helper.plan['files'][183],candidate,Ledger())
            evidence=json.loads((run/'n01-b2-pilot.json').read_bytes())
            self.assertFalse(evidence['fresh_rest_proof']);self.assertFalse(evidence['whole_period_a1'])
            self.assertFalse(pilot.active)

    def test_fit_rejects_remaining_budget_or_unknown_sizes(self):
        helper=self.helper()
        for f in helper.plan['files']:f['estimated_size_mb']='1'
        before=dict(cpu=33400,reads=80*b.GIB,output=b.OUTPUT_DEBIT,wall=1,now=self.now)
        after=dict(cpu=33410,reads=80*b.GIB+1024**3,output=b.OUTPUT_DEBIT+64*1024**2,wall=11,now=self.now+10)
        args=(helper.plan,helper.keys,dict(raw_bytes=50190210),before,after)
        b.fit_remaining(*args,dict(http_attempts=192,response_charged_bytes=687610927),self.amended)
        with self.assertRaises(QualificationError):
            b.fit_remaining(*args,dict(http_attempts=599,response_charged_bytes=687610927),self.amended)
        helper.plan['files'][-1]['estimated_size_mb']='NaN'
        with self.assertRaises(QualificationError):
            b.fit_remaining(*args,dict(http_attempts=192,response_charged_bytes=687610927),self.amended)

    def test_frozen_launch_exact_resources_and_no_build(self):
        argv=c.docker_argv('a'*64)
        self.assertEqual(argv[argv.index('--name')+1],c.NAME)
        self.assertEqual(argv[argv.index('--cpus')+1],'2');self.assertEqual(argv[argv.index('--memory')+1],'2g')
        self.assertEqual(argv[argv.index('--memory-swap')+1],'2g');self.assertEqual(argv[argv.index('--pull')+1],'never')
        self.assertIn('/n/n01-b2-source.zip',argv[-1]);self.assertNotIn('build',argv)
        self.assertNotIn('/srv/primus/src',argv[-1])


if __name__=='__main__':unittest.main()
