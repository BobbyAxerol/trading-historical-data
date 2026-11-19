"""M3 generated accounting/profile/lifecycle tests, not actual commissioning."""
import hashlib
import json
import os
import sqlite3
import unittest
from unittest.mock import patch

from tests import test_okx_f4complete_m2 as previous
from tools.okx_overnight import f4complete_m3_authority as a,f4r_context as c
from tools.okx_overnight import f_finish_budget as finite,f4complete_measurement_budget as b
from tools.okx_overnight import f4_measure_manager as m


class ManagerCorrection(unittest.TestCase):
    def setUp(self):
        self.fixture=previous.ArithmeticCorrection();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.fixture.install();self.db=self.fixture.db;self.now=self.fixture.now+20
        self.raw=b'generated M3 approval'
        task=patch.object(a,'PROPOSAL',hashlib.sha256(self.raw).hexdigest());task.start();self.addCleanup(task.stop)

    def install(self):return a.install(self.db,proposal_raw=self.raw,source_sha256='f'*64,now_ms=self.now)

    def test_append_separate_full_extra_hold_no_reset_or_old_row_edit(self):
        before=finite.status(self.db,binding=a.BINDING,now_ms=self.now)
        original=tuple(self.db.execute('SELECT * FROM reservations WHERE token=?',(a.TOKEN,)).fetchone())
        meta=tuple(self.db.execute('SELECT binding,policy FROM meta').fetchone())
        self.install();after=finite.status(self.db,binding=a.BINDING,now_ms=self.now)
        self.assertEqual(tuple(self.db.execute('SELECT * FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()),original)
        self.assertEqual(tuple(self.db.execute('SELECT binding,policy FROM meta').fetchone()),meta)
        self.assertEqual(after['pending'],before['pending']+1)
        self.assertEqual(after['charged'],{k:before['charged'][k]+a.EXTRA[k] for k in a.EXTRA})
        self.assertEqual(after['new_worker_starts'],before['new_worker_starts'])
        self.assertEqual(after['effective_stage_caps'],before['effective_stage_caps'])
        self.assertEqual({k:sum(v[k] for _,v in a.prep_holds()) for k in a.PREP},a.PREP)

    def test_old_expired_prep_is_not_reopened_but_exact_new_clock_is_allowed(self):
        self.install()
        self.assertEqual(a.pending(self.db,now_ms=(a.parent.PREP_END+60)*1000)[0]['first_epoch'],a.FIRST)
        for stamp in ((a.PREP_END-60)*1000,a.DEADLINE*1000):
            with self.assertRaises(finite.Refused):a.pending(self.db,now_ms=stamp)
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='bad'"):
            with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql)

    def test_unapproved_extra_or_changed_source_never_bypasses_pending_guard(self):
        for token,budget in ((a.EXTRA_TOKEN,a.EXTRA),('7'*64,a.EXTRA)):
            with self.assertRaises(finite.Refused):finite.reserve(self.db,binding=a.BINDING,token=token,
                stage='F4',kind='PREP',source_sha='f'*64,budget=budget,now_ms=self.now)
        self.install()
        self.assertFalse(a.permits_extra_hold(self.db,token=a.EXTRA_TOKEN,stage='F4',kind='PREP',
            budget=a.EXTRA,source_sha='f'*64,now_ms=self.now))

    def test_wrong_card_or_second_install_is_refused_without_new_market(self):
        with self.assertRaises(finite.Refused):a.install(self.db,proposal_raw=b'bad',source_sha256='f'*64,now_ms=self.now)
        self.install()
        with self.assertRaises(finite.Refused):self.install()

    def test_both_holds_settle_full_once_not_one_aggregate_overrun(self):
        self.install()
        for token,budget in a.prep_holds():
            finite.settle(self.db,binding=a.BINDING,token=token,actual=budget,
                outcome='PASS',now_ms=self.now+1)
            with self.assertRaises(finite.Refused):finite.settle(self.db,binding=a.BINDING,
                token=token,actual=budget,outcome='PASS',now_ms=self.now+2)
        status=finite.status(self.db,binding=a.BINDING,now_ms=self.now+3)
        self.assertEqual(status['pending'],0);self.assertIsNone(status['stop_reason'])

    def test_calendar_fresh_fit_uses_full_added_hold_not_original_prep(self):
        from tests.test_okx_f4complete_pipeline import CompletePipeline
        from tools.okx_overnight.f4complete_preflight import calendar_fit
        args,prices=CompletePipeline().prices();prices['prep_debit']=a.PREP
        result=calendar_fit(prices,now_ms=args['now_ms'],charged=args['current_day_charged'],
            prep_wall_millis=args['prep_wall_millis'],policy=a)
        self.assertEqual(result['price_fit']['inclusive_new_price']['cpu_millis'],9758954)
        self.assertEqual(result['price_fit']['prep_debit'],a.PREP)

    def test_exact_old_and_new_cpu_read_output_math(self):
        old=dict(cpu_millis=1157825,read_bytes=18759830816-128*1024**2-1024**3)
        value=b.m3_bounds(old,retained_bytes=150310912,before_native=True)
        self.assertEqual(value['cpu_bound_millis'],2497825)
        self.assertEqual(value['read_bound_bytes'],32852692256)
        self.assertEqual(value['aggregate_output_bound_bytes'],401969152)
        for bad in (dict(old,cpu_millis=old['cpu_millis']+3000),dict(old,read_bytes=40*1024**3)):
            with self.assertRaises(finite.Refused):b.m3_bounds(bad,retained_bytes=150310912,before_native=True)

    def test_explicit_pair_memory_and_system310_bootstrap(self):
        from tools.okx_overnight import f4_production18_native as native,f4_production18_protocol as protocol
        from tools.okx_overnight.f4finish_measure import measurement_limits
        with patch.dict(os.environ,{c.KEY:c.COMPLETE_M3_NAME}):
            context=c.context();self.assertIs(c.authority_module(context['name']),a)
            self.assertEqual(context['native_pair'],('native-26-2g','native-27-1g'))
            self.assertEqual(context['prep_end'],1795091400)
            compile(protocol.system_metadata_bootstrap('/tmp/generated.zip','a'*64,context_name=context['name']),'<fixture>','exec')
            with patch.object(native,'CONTEXT',context):
                for number,memory in ((26,2),(27,1)):
                    self.assertEqual(native.folder_for(number,memory).name,'native-%d-%dg'%(number,memory))
                    with self.assertRaises(AssertionError):native.folder_for(number,3-memory)
                with self.assertRaises(AssertionError):native.folder_for(28,2)
            self.assertEqual(measurement_limits(context['name']),(150,8*1024**3,192*1024**2))

    def facts(self):
        return dict(Id='fixture.service',Slice='primus-build.slice',LoadState='loaded',ActiveState='active',SubState='exited',RemainAfterExit='yes',
            MainPID='0',Result='success',ExecMainCode='1',ExecMainStatus='0',NRestarts='0',
            MemoryMax=str(2*1024**3),MemorySwapMax='0',CPUQuotaPerSecUSec='1s',PrivateNetwork='yes',
            NoNewPrivileges='yes',CapabilityBoundingSet='',InvocationID='a'*32,
            ControlGroup='/primus.slice/primus-build.slice/fixture.service',CPUUsageNSec='12345',
            ExecMainExitTimestampMonotonic='123')

    def test_unloaded_defaults_or_live_unit_are_never_terminal_profile(self):
        valid=self.facts();self.assertIs(m.checked(valid,memory=2*1024**3),valid)
        for key,value in (('LoadState','not-found'),('MemoryMax','infinity'),('MemorySwapMax','infinity'),
                ('PrivateNetwork','no'),('SubState','running'),('MainPID','123'),('RemainAfterExit','no'),
                ('NRestarts','1'),('CPUUsageNSec','[not set]')):
            with self.subTest(key=key),self.assertRaises((AssertionError,ValueError)):
                m.checked(dict(valid,**{key:value}),memory=2*1024**3)

    def test_kernel_proof_requires_matching_actual_invocation_nooom_and_no_privileges(self):
        facts=self.facts();value=dict(uid=1000,euid=1000,pid=123,invocation='a'*32,boot='b'*32,
            cgroup='/sys/fs/cgroup'+facts['ControlGroup'],cpu_max='100000 100000',
            memory_max=str(2*1024**3),swap_max='0',memory_events={'oom':'0','oom_kill':'0'},
            no_new_privileges='1',cap_bnd='0'*16,interfaces=['lo'])
        m.checked_kernel(value,value,facts,memory=2*1024**3)
        m.checked(dict(facts,ControlGroup=''),memory=2*1024**3)
        m.checked_kernel(value,value,dict(facts,ControlGroup=''),memory=2*1024**3)
        for bad in (dict(value,invocation='b'*32),dict(value,interfaces=['lo','eth0']),
                dict(value,memory_events={'oom':'0','oom_kill':'1'}),dict(value,cap_bnd='1'*16)):
            with self.assertRaises(AssertionError):m.checked_kernel(value,bad,facts,memory=2*1024**3)

    def test_predecessor_journal_never_turns_missing_cost_into_zero(self):
        base=dict(_PID='1',_UID='0',UNIT=a.OLD_UNIT,INVOCATION_ID=a.OLD_INVOCATION,
            _BOOT_ID='256e89c6ea8a4619bcf852181dd05cd5')
        rows=[dict(base,CPU_USAGE_NSEC=str(a.OLD_MANAGER_CPU)),
            dict(base,MESSAGE_ID='7ad2d189f7e94e70a38c781354912448')]
        self.assertEqual(a.checked_old_journal(rows),44010490000)
        for wrong in ([],rows[:1],[dict(v,_PID='2') for v in rows],rows+rows):
            with self.assertRaises(finite.Refused):a.checked_old_journal(wrong)


if __name__=='__main__':unittest.main()
