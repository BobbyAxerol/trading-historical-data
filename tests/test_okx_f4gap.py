"""Generated offline proofs only; never a runtime admission or source proof."""
from contextlib import contextmanager
import copy
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f4gap_authority as a,f4gap_probe as p
from tools.okx_overnight import f_finish_budget as f,n04_budget as d
from tools.okx_overnight.f_finish_f4_meter import binding,policy

NOW=a.FIRST*1000+10000
SRC='d'*64
SCOPE='c'*64


def body():
    return dict(a.expected(),source_sha256=SRC,predecessor_proof_sha256='e'*64,
        manifest_bridge_sha256='f'*64)


@contextmanager
def ledger():
    """Isolated fixture DBs. No hard-coded runtime path is ever opened."""
    with tempfile.TemporaryDirectory() as directory:
        db=sqlite3.connect(':memory:',isolation_level=None)
        f.create(db,binding=a.BINDING,now_ms=NOW)
        budget=f.costs(cpu_millis=1000,read_bytes=4096,output_bytes=4096,requests=20,response_bytes=200000)
        old=('F4','WORKER','FAILED','SOURCE_EMPTY_BNB_NATIVE_METRICS_RETAINED',
            '19eb883fc55da85fee393351af213f0f949ee7567cdc4242ee19e0e3ab143f16')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
            (a.parent.WORKER_TOKEN,old[0],old[1],old[4],f.encoded(budget).decode(),
             f.encoded(dict(budget,requests=9,response_bytes=137521)).decode(),old[2],old[3],NOW-1,NOW-1,9,137521))
        from tools.okx_overnight.f4r_authority import immutable_record
        immutable_record(db,a.TABLE,body())
        with patch.object(a.parent,'authority',return_value=({},a.PARENT_SHA)), \
                patch.dict('os.environ',PRIMUS_HMD_F4_CONTEXT='F4_SOURCE_GAP_20261121_STAGE8_CORRECTED'), \
                patch.object(f,'effective_caps',return_value=a.FINITE_CAPS), \
                patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=a.STAGE_CAP)):
            f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=SRC,
                budget=a.PREP,now_ms=NOW)
            f.reserve(db,binding=a.BINDING,token=a.PROBE_TOKEN,stage='F4',kind='PROBE',source_sha=SRC,
                budget=a.PROBE,now_ms=NOW)
            with d.DailyLedger(Path(directory)/'shared.sqlite',binding=binding(a.BINDING,SCOPE),
                    policy_digest=policy(SCOPE),now_ms=NOW) as shared:
                yield p.ProbeLedger(shared,db,activation=a.BINDING,token=a.PROBE_TOKEN,scope=SCOPE,now_ms=NOW),Path(directory)
        db.close()


def result(item,stamps):
    rows=[[str(t),'1','2','3'] if item['kind']=='open_interest' else [str(t),'1.234567890123456789012345'] for t in stamps]
    raw=json.dumps(dict(code='0',msg='',data=rows)).encode()
    return dict(rows=rows,raw=raw,token='a'*64,receipt=dict(observed_at_ms=NOW))


def observations(*,old_empty=False,end=None):
    plan=p.plan(NOW)
    end=plan['eligible_end_ms'] if end is None else end
    stamps=list(range(end-p.STEP,end-101*p.STEP,-p.STEP))
    return [p.inspect(item,result(item,[] if old_empty and item['variant']=='old' else stamps))
        for item in plan['requests']]


class GapAuthorityTests(unittest.TestCase):
    def test_exact_clocks_and_inclusive_caps(self):
        self.assertEqual(a.PREP_END,1795258800);self.assertEqual(a.DEADLINE,1795330800)
        self.assertEqual(a.NEW['cpu_millis'],24000000)
        self.assertEqual(a.FINITE_CAPS['cpu_millis'],186000000)
        self.assertEqual(a.STAGE_CAP,(112000000,1920*f.GIB,82*f.GIB))
        self.assertNotEqual(a.WORKER_TOKEN,a.parent.WORKER_TOKEN)
        self.assertFalse(a.expected()['worker_admitted']);self.assertFalse(a.expected()['market_retry'])

    def test_typed_closed_authority_rejects_drift_and_bool(self):
        a.validate(body())
        for key,value in [('max_market_generations',True),('prep_end_epoch',a.PREP_END+1),
                ('manifest_sha256','1'*64),('old_costs_reset',True),('extra',1)]:
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(dict(body(),**{key:value}))

    def test_only_quiescent_new_generation_can_install(self):
        with ledger() as (meter,_):
            with self.assertRaises(f.Refused):
                a.install(meter.fdb,proposal_raw=b'not-card',amendment_raw=b'not-amendment',source_sha256=SRC,
                    predecessor_proof_sha256='e'*64,manifest_bridge_sha256='f'*64,now_ms=NOW)
            with self.assertRaises(sqlite3.IntegrityError):
                meter.fdb.execute('UPDATE '+a.TABLE+' SET sha256=?',('a'*64,))

    def test_old_conservative_debit_cannot_be_refunded(self):
        with ledger() as (meter,_):
            row=meter.fdb.execute('SELECT actual FROM reservations WHERE token=?',(a.parent.WORKER_TOKEN,)).fetchone()
            actual=json.loads(row[0]);actual['cpu_millis']=0
            meter.fdb.execute('UPDATE reservations SET actual=? WHERE token=?',
                (json.dumps(actual),a.parent.WORKER_TOKEN))
            with self.assertRaises(f.Refused):a.authority(meter.fdb)

    def test_caps_only_apply_after_exact_authenticated_predecessor(self):
        with ledger() as (meter,_):
            old=dict(f.CAPS,read_bytes=a.parent.FINITE_READ_CAP)
            self.assertEqual(a.effective_caps(meter.fdb,old),a.FINITE_CAPS)
            with self.assertRaises(f.Refused):a.effective_caps(meter.fdb,f.CAPS)
            self.assertEqual(a.effective_stages(meter.fdb,dict(f.STAGES,F4=a.parent.STAGE_CAP))['F4'],a.STAGE_CAP)
            with self.assertRaises(f.Refused):a.effective_stages(meter.fdb,f.STAGES)

    def test_no_second_probe_or_arbitrary_pending_hold(self):
        with ledger() as (meter,_):
            for token in (a.PROBE_TOKEN,'a'*64):
                with self.subTest(token=token),self.assertRaises(f.Refused):
                    f.reserve(meter.fdb,binding=a.BINDING,token=token,stage='F4',kind='PROBE',
                        source_sha=SRC,budget=a.PROBE,now_ms=NOW)

    def test_probe_does_not_authorize_original_worker_adapter(self):
        from tools.okx_overnight.f_finish_f4_meter import CommissionLedger
        with ledger() as (meter,_),self.assertRaises(QualificationError):
            CommissionLedger(meter.shared,meter.fdb,activation=a.BINDING,token=a.PROBE_TOKEN,
                scope=SCOPE,now_ms=NOW)


class GapProbeTests(unittest.TestCase):
    def test_exact_sixty_queries_and_no_interval_population_substitute(self):
        plan=p.plan(NOW);p.validate_plan(plan)
        self.assertEqual(len(plan['requests']),60)
        self.assertEqual({r['params']['period'] for r in plan['requests']},{'5m'})
        self.assertEqual(len({r['instrument']['inst_id'] for r in plan['requests']}),5)
        self.assertEqual(len({r['path'] for r in plan['requests']}),4)
        self.assertEqual(plan['old_end_ms']-plan['old_start_ms'],100*p.STEP)
        for changes in ({'max_requests':65},{'frozen_ms':True},{'extra':1}):
            with self.assertRaises(QualificationError):p.validate_plan(dict(plan,**changes))

    def test_modified_or_missing_planned_query_refuses(self):
        plan=p.plan(NOW)
        for field,value in [('period','1H'),('instId','XRP-USDT-SWAP'),('limit','101')]:
            changed=copy.deepcopy(plan);changed['requests'][0]['params'][field]=value
            with self.assertRaises(QualificationError):p.validate_plan(changed)
        changed=copy.deepcopy(plan);changed['requests'].pop()
        with self.assertRaises(QualificationError):p.validate_plan(changed)

    def test_native_numeric_schema_precision_and_duplicate_checks(self):
        item=p.plan(NOW)['requests'][1];stamp=p.plan(NOW)['eligible_end_ms']-p.STEP
        report=p.inspect(item,result(item,[stamp]));self.assertEqual(report['rows'],1)
        for stamps in ([stamp,stamp],[stamp-p.STEP,stamp],[(NOW//p.STEP+2)*p.STEP]):
            with self.assertRaises(QualificationError):p.inspect(item,result(item,stamps))
        value=result(item,[stamp]);value['rows'][0][1]='NaN'
        with self.assertRaises(QualificationError):p.inspect(item,value)

    def test_old_empty_is_unresolved_not_eof_but_recent_can_pass(self):
        rows=observations(old_empty=True);proof=p.source_proof(rows,now_ms=NOW)
        self.assertEqual(proof['status'],'SOURCE_PROOF_ONLY_NOT_COMMISSIONING')
        self.assertEqual(len(proof['old_source_empty_streams']),20)
        self.assertEqual(proof['bootstrap_end_ms']-proof['bootstrap_start_ms'],72*p.STEP)
        self.assertFalse(proof['consumer_released']);self.assertFalse(proof['updater_commissioned'])
        self.assertTrue(all(r['source_disposition']=='SOURCE_EMPTY_UNRESOLVED' and not r['eof']
            for r in rows if r['variant']=='old'))

    def test_recent_bnb_empty_stops_full_scope_without_dropping_bnb(self):
        rows=observations()
        for r in rows:
            if r['variant']=='latest' and r['inst_id']=='BNB-USDT-SWAP':
                r.update(rows=0,timestamps_ms=[],min_ms=None,max_ms=None,source_disposition='SOURCE_EMPTY_UNRESOLVED')
        proof=p.source_proof(rows,now_ms=NOW)
        self.assertEqual(proof['status'],'STOP_RECENT_SOURCE_PROOF_INCOMPLETE')
        self.assertEqual(sum(r.get('reason')=='RECENT_SOURCE_EMPTY_UNRESOLVED' for r in proof['faults']),4)

    def test_missing_native_stream_is_not_a_partial_success(self):
        rows=observations()
        with self.assertRaises(QualificationError):p.source_proof(rows[:-1],now_ms=NOW)
        rows[-1]=copy.deepcopy(rows[0])
        with self.assertRaises(QualificationError):p.source_proof(rows,now_ms=NOW)

    def test_recent_gap_and_stale_watermark_refuse(self):
        rows=observations();rows[0]['timestamps_ms'].pop(5)
        self.assertTrue(p.source_proof(rows,now_ms=NOW)['faults'])
        end=p.plan(NOW)['eligible_end_ms']-40*60000
        proof=p.source_proof(observations(end=end),now_ms=NOW)
        self.assertIn('SOURCE_COMMON_WATERMARK_STALE_OR_ABSENT',[r['reason'] for r in proof['faults']])

    def test_probe_wire_rejects_any_query_outside_frozen_plan_before_transport(self):
        with ledger() as (meter,root):
            wire=p.ProbeWire(probe_plan=p.plan(NOW),ledger=meter,root=root,cycle='e'*64,
                clock_ms=lambda:NOW,guard=lambda _:None,growth=lambda:0)
            item=p.plan(NOW)['requests'][0];wire._validate(item['path'],item['params'])
            for params in (dict(item['params'],limit=100),dict(item['params'],ccy='BTC'),
                    dict(item['params'],period='1H')):
                with self.assertRaises(QualificationError):wire._validate(item['path'],params)
            with self.assertRaises(QualificationError):wire._validate('/api/v5/trade/order',item['params'])

    def test_actual_dual_wire_fsymmetric_raw_and_financial_settlement(self):
        with ledger() as (meter,root):
            item=p.plan(NOW)['requests'][0]
            raw=result(item,[p.plan(NOW)['eligible_end_ms']-p.STEP])['raw']
            wire=p.ProbeWire(probe_plan=p.plan(NOW),ledger=meter,root=root,cycle='e'*64,
                clock_ms=lambda:NOW,guard=lambda _:None,growth=lambda:0,
                transport=lambda *args:(raw,dict(http_status=200,retry_after=0)))
            record=wire.get(item['path'],item['params'])
            self.assertEqual((root/record['token']/'response.bin').read_bytes(),raw)
            self.assertEqual(meter._finite(NOW)['gets'],1)
            self.assertEqual(meter._finite(NOW)['response'],len(raw))
            self.assertEqual(meter.shared.totals(NOW//d.DAY)['requests'],1)
            self.assertEqual(meter.shared.totals(NOW//d.DAY)['response_bytes'],len(raw))
            self.assertEqual(meter.db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0],0)

    def test_unknown_response_stays_pending_and_blocks_another_get(self):
        with ledger() as (meter,root):
            item=p.plan(NOW)['requests'][0]
            def fail(*_):raise TimeoutError('fixture')
            wire=p.ProbeWire(probe_plan=p.plan(NOW),ledger=meter,root=root,cycle='e'*64,
                clock_ms=lambda:NOW,guard=lambda _:None,growth=lambda:0,transport=fail)
            with self.assertRaises(TimeoutError):wire.get(item['path'],item['params'])
            self.assertEqual(meter._finite(NOW)['gets'],1)
            self.assertEqual(meter.db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0],1)
            with self.assertRaises(QualificationError):wire.get(item['path'],item['params'])


class GapHostProfileTests(unittest.TestCase):
    def test_probe_narrows_only_current_scope_to_one_gib(self):
        from tools.okx_overnight import f4_host_profile as h,n02_tests
        identity=(123,'456',h.PREFIX+'primus-build-123-456.scope','primus-build-123-456.scope')
        expected=dict(h.LIMITS,**{'memory.max':str(f.GIB)})
        with patch.object(n02_tests,'normal_slot',return_value={}), \
                patch.object(h,'identity',return_value=identity), \
                patch.object(h,'observed',side_effect=[dict(h.LIMITS),expected]), \
                patch.object(h.subprocess,'run') as run:
            report=h.enforce(memory_bytes=f.GIB)
        self.assertEqual(report['actual_limits'],expected)
        self.assertIn('MemoryMax='+str(f.GIB),run.call_args.args[0])
        self.assertFalse(report['global_launcher_changed'])

    def test_profile_cannot_increase_or_accept_boolean(self):
        from tools.okx_overnight import f4_host_profile as h
        for memory in (True,4*f.GIB,0,'1073741824'):
            with self.subTest(memory=memory),self.assertRaises(QualificationError):h.enforce(memory_bytes=memory)


if __name__=='__main__':unittest.main()
