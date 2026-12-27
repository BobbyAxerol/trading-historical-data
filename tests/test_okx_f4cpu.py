"""Generated contracts only; not live source/data/commissioning evidence."""
from contextlib import ExitStack
import hashlib
import json
import os
import sqlite3
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4cpu as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight import n04_budget as daily,f4now_day as day
from tools.okx_overnight.f4r_authority import immutable_record
from tests.test_okx_f4mirror import sparse

def body():return dict(a.expected(),source_commit='a'*40,source_sha256='b'*64,
    retained_sha256='c'*64,old_rows_sha256='d'*64)

class CPU(unittest.TestCase):
    def test_context_preserves_original_worker_and_new_ids(self):
        with patch.dict(os.environ,{c.KEY:c.CPU_NAME}):
            self.assertIs(c.authority_module(c.CPU_NAME),a)
            self.assertEqual(c.context()['native_pair'],('native-132-2g','native-133-1g'))
            self.assertEqual(c.context()['worker_token'],a.parent.WORKER_TOKEN)
            self.assertNotEqual(a.CPU_TOKEN,a.TOKEN)
            self.assertEqual(c.context()['stage_name'],'f4-stage-10')

    def test_only_exact_aggregate_cpu_read_caps_change(self):
        for name,cpu,read in (('FINITE_CAPS',275300000,4764192473088),('WHOLE_CAPS',433300000,8825084051456)):
            current,old=getattr(a,name),getattr(a.parent,name)
            self.assertEqual((current['cpu_millis'],current['read_bytes']),(cpu,read))
            self.assertEqual({k:v for k,v in current.items() if k not in ('cpu_millis','read_bytes')},
                {k:v for k,v in old.items() if k not in ('cpu_millis','read_bytes')})
        self.assertEqual(a.STAGE_CAP,(201300000,3560527888384,a.parent.STAGE_CAP[2]))
        self.assertEqual(a.DATED_CAPS,a.parent.DATED_CAPS)
        self.assertEqual(a.DAY_CAPS,a.parent.DAY_CAPS)
        self.assertEqual(a.ADDITION['cpu_millis'],6954532)
        self.assertEqual(a.ADDITION['requests'],0)

    def test_card_mutation_and_bool_never_grant_authority(self):
        a.validate(body())
        for key,value in (('combined_cpu_millis',12000001),('new_market_starts',False),
            ('old_costs_reset',True),('native_numbers',[130,131]),('wait_end_epoch',a.WAIT_END+1),
            ('retained_wait_seconds',0),('financial_worker_token',a.CPU_TOKEN)):
            wrong=body();wrong[key]=value
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(wrong)

    def test_fixed_full_clock_and_one_ram_window(self):
        a.clock(a.WAIT_END-1,initial=True)
        for now in (a.WAIT_END,a.PREP_END,True,float('nan'),float('inf')):
            with self.subTest(now=now),self.assertRaises(f.Refused):a.clock(now,initial=True)
        first=a.WAIT_END-901;a.ram_clock(first,first+900,first+899)
        for end,now in ((first+901,first),(first+900,first+900),(first+900,first-1)):
            with self.assertRaises(f.Refused):a.ram_clock(first,end,now)

    def test_absence_does_not_activate_cpu_or_sparse_grant(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.CPU_NAME}):
            self.assertFalse(a.permits_extra_hold(db,token=a.TOKEN,stage='F4',kind='PREP',
                budget=a.PREP,source_sha='b'*64,now_ms=(a.WAIT_END-1)*1000))
            self.assertEqual(a.effective_caps(db,{'old':1}),{'old':1})

    def test_real_sparse_report_does_not_need_financial_only_tables(self):
        with sparse() as db,patch.dict(os.environ,{c.KEY:c.CPU_NAME}),patch.object(day,'a',a):
            old=db.execute('SELECT sha256 FROM '+a.parent.TABLE).fetchone()[0]
            with patch.object(a,'OLD_AUTHORITY',old):
                immutable_record(db,a.TABLE,body())
                state=daily.status(db,binding='a'*64,policy='b'*64,now_ms=a.parent.parent.parent.terms.START_MS)
                self.assertEqual(state['caps'],a.parent.parent.parent.terms.EXCEPTION)
                self.assertEqual(state['charged'],daily.costs())
                self.assertFalse(db.execute("SELECT 1 FROM sqlite_master WHERE name='f4_cache_prefreeze_path_correction_20261125'").fetchone())

    def test_sparse_missing_parent_and_corrupted_record_fail_closed(self):
        for table in (a.TABLE,a.parent.TABLE):
            with self.subTest(table=table),sparse() as db,patch.dict(os.environ,{c.KEY:c.CPU_NAME}),patch.object(day,'a',a):
                old=db.execute('SELECT sha256 FROM '+a.parent.TABLE).fetchone()[0]
                with patch.object(a,'OLD_AUTHORITY',old):
                    immutable_record(db,a.TABLE,body());db.execute('DROP TABLE '+table)
                    if table==a.TABLE:
                        with self.assertRaises(Exception):a.authority(db)
                    else:
                        with self.assertRaises(Exception):daily.status(db,binding='a'*64,policy='b'*64,now_ms=a.parent.parent.parent.terms.START_MS)

    def test_exact_six_holds_old_bytes_and_no_foreign_grant(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.CPU_NAME}):
            f.create(db,binding=a.BINDING,now_ms=(f.ACTIVATED+1)*1000)
            for token in (a.parent.parent.parent.TOKEN,a.HOST_TOKEN,a.WORKER_TOKEN,a.parent.parent.TOKEN):
                db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                    (token,'F4','PREP','e'*64,f.encoded(f.costs()).decode(),'PENDING',(f.ACTIVATED+1)*1000))
            value=dict(body(),old_rows_sha256=hashlib.sha256(f.encoded(a.old_rows(db))).hexdigest())
            with patch.object(a,'authority',return_value=(value,'a'*64)):
                a.holds(db,added=())
                for token,cap,kind in ((a.TOKEN,a.PREP,'PREP'),(a.CPU_TOKEN,a.SUPPLEMENT,'CPU_SUPPLEMENT')):
                    args=dict(token=token,stage='F4',kind=kind,budget=cap,source_sha='b'*64,now_ms=(a.WAIT_END-1)*1000)
                    with patch.object(a,'exists',return_value=True):self.assertTrue(a.permits_extra_hold(db,**args))
                    db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                        (token,'F4',kind,'b'*64,f.encoded(cap).decode(),'PENDING',(a.WAIT_END-1)*1000))
                a.holds(db,added=(a.TOKEN,a.CPU_TOKEN))
                db.execute('UPDATE reservations SET gets=1 WHERE token=?',(a.CPU_TOKEN,))
                with self.assertRaises(f.Refused):a.holds(db,added=(a.TOKEN,a.CPU_TOKEN))
                db.execute('UPDATE reservations SET gets=0 WHERE token=?',(a.CPU_TOKEN,))
                db.execute('UPDATE reservations SET response=1 WHERE token=?',(a.HOST_TOKEN,))
                with self.assertRaises(f.Refused):a.holds(db,added=(a.TOKEN,a.CPU_TOKEN))

    def test_settlement_full_upper_preserves_all_failed_costs(self):
        with patch.object(a,'pending'),patch.object(f,'settle') as settled:
            a.settle_preparation(None,now_ms=123)
            rows=[v.kwargs for v in settled.call_args_list]
            self.assertEqual([r['token'] for r in rows],[a.parent.parent.parent.TOKEN,a.parent.parent.TOKEN,a.TOKEN])
            self.assertEqual([r['actual']['cpu_millis'] for r in rows],[3600000,5000000,5000000])
            self.assertEqual(rows[0]['outcome'],'FAILED')
            self.assertEqual(rows[0]['fault'],'F4_PRIOR_MATCHING_CPU_PHASE_STOP')
        with patch.object(a,'worker_limit') as check,patch.object(f,'settle') as settle:
            a.settle_cpu(None,now_ms=123);check.assert_called_once_with(None)
            self.assertEqual(settle.call_args.kwargs['actual'],a.SUPPLEMENT)
            self.assertEqual(settle.call_args.kwargs['token'],a.CPU_TOKEN)

    def test_linked_limit_preserves_row_and_rejects_foreign_or_mutated_grants(self):
        from tools import f4_host_recovery_20261125 as financial
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.object(a,'authority',return_value=(body(),'a'*64)):
            db.execute('CREATE TABLE reservations(token,stage,kind,source_sha,reserved,actual,state,fault,gets,response)')
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,0,0)',
                (a.WORKER_TOKEN,'F4','WORKER',financial.ZIP,f.encoded(financial.WORKER_LIMIT).decode(),'PENDING'))
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,0,0)',
                (a.CPU_TOKEN,'F4','CPU_SUPPLEMENT','b'*64,f.encoded(a.SUPPLEMENT).decode(),'PENDING'))
            old=db.execute('SELECT * FROM reservations WHERE token=?',(a.WORKER_TOKEN,)).fetchone()
            self.assertEqual(a.worker_limit(db),dict(financial.WORKER_LIMIT,cpu_millis=12000000))
            self.assertEqual(db.execute('SELECT * FROM reservations WHERE token=?',(a.WORKER_TOKEN,)).fetchone(),old)
            for token,column,value in ((a.CPU_TOKEN,'gets',1),(a.CPU_TOKEN,'response',1),
                (a.CPU_TOKEN,'kind','WORKER'),(a.WORKER_TOKEN,'reserved','{}'),(a.WORKER_TOKEN,'state','PASS')):
                old_value=db.execute('SELECT '+column+' FROM reservations WHERE token=?',(token,)).fetchone()[0]
                db.execute('UPDATE reservations SET '+column+'=? WHERE token=?',(value,token))
                with self.subTest(column=column),self.assertRaises(f.Refused):a.worker_limit(db)
                db.execute('UPDATE reservations SET '+column+'=? WHERE token=?',(old_value,token))

    def test_source_join_dispatch_does_not_relabel_old_native_receipts(self):
        from tools.okx_overnight import f4dated_authority as dated
        with patch.dict(os.environ,{c.KEY:c.CPU_NAME}),patch.object(a,'financial_source',return_value='a'*64) as checked:
            self.assertEqual(dated.financial_source(None,token=a.WORKER_TOKEN,executable_sha256='b'*64),'a'*64)
            checked.assert_called_once_with(None,token=a.WORKER_TOKEN,executable_sha256='b'*64)

    def test_full_initial_pair_envelope_and_conditional_correction(self):
        for key in ('cpu_millis','read_bytes','output_bytes'):self.assertLessEqual(a.whole_plan()[key],a.PREP[key])
        actions=a.plan()['actions']
        for key in ('cpu_millis','read_bytes','output_bytes'):
            initial=sum(v[key] for v in actions.values())
            self.assertLessEqual(initial,a.PREP[key])
        # A second pair is conditional on FAILED+REMAINING actually fitting;
        # max4 starts is never a promise of two prepaid complete executions.
        self.assertEqual(a.expected()['max_native_starts'],4)
        self.assertEqual(a.whole_plan()['wall_seconds'],10800)

    def test_coordinator_wait_debit_never_resets_or_turns_into_new_grant(self):
        from tools import f4_cpu_chain_20261126 as chain
        left=chain.a.WAIT_CAP-chain.a.RETAINED_WAIT
        self.assertEqual(chain.wait_remaining([]),left)
        self.assertEqual(chain.wait_remaining([100,200]),left-300)
        for values in ([left+1],[True],[-1]):
            with self.assertRaises(f.Refused):chain.wait_remaining(values)
        chain.clock(chain.a.WAIT_END-1)
        with self.assertRaises(f.Refused):chain.clock(chain.a.WAIT_END)

    def test_readmission_uses_new_folder_and_retains_every_old_pin(self):
        from tools import f4_cpu_chain_20261126 as chain
        self.assertNotEqual(chain.FOLDER,chain.RETAINED_FOLDER)
        self.assertEqual(len(chain.RETAINED_PINS),6)
        self.assertIn('STOP.json',chain.RETAINED_PINS)
        with patch.object(chain,'predecessor_witness',return_value={'additional_wait_seconds':1}),\
                TemporaryDirectory() as folder,patch.object(chain,'FOLDER',Path(folder)):
            self.assertEqual(chain.charges(),[1])
            left=chain.a.WAIT_CAP-chain.a.RETAINED_WAIT
            self.assertEqual(chain.wait_remaining(chain.charges()),left-1)
            Path(folder,'begin-slot-wait-debit.json').write_text(json.dumps({'wait_seconds_upper':2}))
            self.assertEqual(chain.charges(),[1,2])
            self.assertEqual(chain.wait_remaining(chain.charges()),left-3)

    def test_readmission_predecessor_missing_or_mutated_file_fails_closed(self):
        from tools import f4_cpu_chain_20261126 as chain
        with TemporaryDirectory() as folder,patch.object(chain,'RETAINED_FOLDER',Path(folder)):
            with self.assertRaises(f.Refused):chain.predecessor_witness()
            for name in chain.RETAINED_PINS:Path(folder,name).write_bytes(b'changed')
            with self.assertRaises(f.Refused):chain.predecessor_witness()

    def test_coordinator_releases_slot_at_each_separate_pin_boundary(self):
        from tools import f4_cpu_chain_20261126 as chain
        with patch.object(chain,'activate') as activate,patch.object(chain,'authenticated'),\
                patch.object(chain,'native_pin') as pinned:
            self.assertEqual(chain.phase('qualify'),(('begin','freeze_a'),'NATIVE_A_PIN_COMMIT_REQUIRED'))
            activate.assert_called_once_with();pinned.assert_not_called()
            self.assertEqual(chain.phase('continue_a'),(('native_a','freeze_b'),'NATIVE_B_PIN_COMMIT_REQUIRED'))
            pinned.assert_called_once_with('native_a')
            self.assertEqual(chain.phase('continue_b'),(('native_b','finite','ongoing'),'QUALIFICATION_COMPLETE'))
            self.assertEqual(pinned.call_args.args,('native_b',))
            with self.assertRaises(ValueError):chain.phase('retry')

    def test_native_pin_requires_actual_freeze_and_separate_committed_hashes(self):
        from tools import f4_cpu_chain_20261126 as chain
        with TemporaryDirectory() as directory,patch.dict(os.environ,{c.KEY:c.CPU_NAME}):
            base=Path(directory);root=base/'root';folder=base/'controller';folder.mkdir()
            native=root/'native-132-2g';native.mkdir(parents=True)
            config=dict(source_commit='a'*40,source_zip_sha256='b'*64,
                params=dict(expected_test_ids_sha256='c'*64))
            raw=json.dumps(config).encode();(native/'config.json').write_bytes(raw)
            result=folder/'freeze_a-queue-result.json'
            result.write_text(json.dumps(dict(exit_code=0,action_started=True)))
            card=(' '.join((chain.sha(raw),'b'*64,'c'*64))).encode()
            (base/chain.a.EXECUTION_DOC).write_bytes(card)
            def git(argv,**kwargs):return card if argv[1]=='show' else b'd'*40+b'\n'
            with patch.object(chain,'ROOT',root),patch.object(chain,'FOLDER',folder),\
                    patch.object(chain,'REPO',base),patch.object(chain.subprocess,'check_output',side_effect=git):
                chain.native_pin('native_a')
                (base/chain.a.EXECUTION_DOC).write_bytes(b'uncommitted')
                with self.assertRaises(f.Refused):chain.native_pin('native_a')
                (base/chain.a.EXECUTION_DOC).write_bytes(card)
                result.write_text(json.dumps(dict(exit_code=1,action_started=True)))
                with self.assertRaises(f.Refused):chain.native_pin('native_a')

if __name__=='__main__':unittest.main()
