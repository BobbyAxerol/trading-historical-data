"""Bounded stdlib fixtures. Not qualification of the unchanged worker ZIP."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from tools import f4_host_recovery_20261125 as r


class Recovery(unittest.TestCase):
    def unit(self):
        return dict(ActiveState='failed', MainPID='0', ExecMainStatus='1', NRestarts='0',
            Result='exit-code', ExecMainExitTimestamp='Wed 2026-11-25 13:14:14 UTC',
            ExecStart='/usr/bin/python3 -B -m tools.okx_overnight.f4cache_prefreeze_control commissioning',
            InvocationID='a'*32)

    def row(self):
        return dict(id=r.WORK, kind='work', state='PENDING', actual=None,
            reserved=json.dumps(r.WORK_LIMIT), started_ms=1795612446778,
            deadline_ms=1795620520982, day=20782, ordinal=0, item=r.ZIP,
            cycle='88e23200bad1a6bb08f3fd0163eb1dcba667bb15f070a8e2e53eedb09ea6e74c')

    def test_exact_terminal(self):
        self.assertEqual(r.terminal(self.unit(),now_ms=1795613000000),1795612454000)

    def test_live_restart_different_command_or_clock_refused(self):
        for key,value in [('MainPID','42'),('ActiveState','active'),('NRestarts','1'),
            ('ExecMainStatus','0'),('Result','success'),('InvocationID',''),
            ('ExecStart','python -m other'),('ExecMainExitTimestamp','Wed 2026-11-25 13:15:14 UTC')]:
            with self.subTest(key=key):
                unit=self.unit();unit[key]=value
                with self.assertRaises(RuntimeError):r.terminal(unit,now_ms=1795613000000)

    def test_future_terminal_refused(self):
        with self.assertRaises(RuntimeError):r.terminal(self.unit(),now_ms=1795612453000)

    def test_retains_full_six_dimensional_price(self):
        self.assertEqual(r.stopped_row(self.row(),now_ms=1795614000000,
            terminal_ms=1795612454000),r.WORK_LIMIT)

    def test_no_late_backdate_or_different_work(self):
        for key,value in [('id','a'*64),('kind','get'),('state','SETTLED'),('day',20783),
            ('actual','{}'),('ordinal',1),('started_ms',1795612446779),('item','b'*64),
            ('deadline_ms',1795620520983),('cycle','c'*64),('reserved','{}')]:
            with self.subTest(key=key):
                row=self.row();row[key]=value
                with self.assertRaises(RuntimeError):r.stopped_row(row,now_ms=1795614000000,
                    terminal_ms=1795612454000)
        for clock in (1795612453999,1795620580983,1795651200000):
            with self.subTest(clock=clock),self.assertRaises(RuntimeError):
                r.stopped_row(self.row(),now_ms=clock,terminal_ms=1795612454000)

    def test_original_worker_only(self):
        row=('F4','WORKER',r.ZIP,'PENDING',json.dumps(r.WORKER_LIMIT),None,0,0,None)
        self.assertEqual(r.worker_row(row),row)
        for index,value in [(0,'F3'),(2,'a'*64),(3,'PASS'),(5,'{}'),(6,1),(7,1),(8,'X')]:
            altered=list(row);altered[index]=value
            with self.subTest(index=index),self.assertRaises(RuntimeError):r.worker_row(tuple(altered))

    def test_closeout_calls_original_api_with_real_now_full_upper(self):
        shared=Mock();shared.db.execute.return_value.fetchone.return_value=self.row()
        evidence=dict(terminal=self.unit(),failure_sha256=r.FAILURE,no_worker=True,work_token=r.WORK)
        r.close_stopped(shared,evidence=evidence,now_ms=1795614000000,growth_bytes=123)
        shared.settle.assert_called_once_with(r.WORK,actual=r.WORK_LIMIT,
            growth_bytes=123,now_ms=1795614000000)

    def test_expired_closeout_never_writes(self):
        shared=Mock();shared.db.execute.return_value.fetchone.return_value=self.row()
        evidence=dict(terminal=self.unit(),failure_sha256=r.FAILURE,no_worker=True,work_token=r.WORK)
        with self.assertRaises(RuntimeError):r.close_stopped(shared,evidence=evidence,
            now_ms=1795620580983,growth_bytes=123)
        shared.settle.assert_not_called()

    def test_wrong_failure_never_writes(self):
        for key,value in [('failure_sha256','a'*64),('no_worker',False),('work_token','b'*64)]:
            shared=Mock();evidence=dict(terminal=self.unit(),failure_sha256=r.FAILURE,
                no_worker=True,work_token=r.WORK);evidence[key]=value
            with self.subTest(key=key),self.assertRaises(RuntimeError):
                r.close_stopped(shared,evidence=evidence,now_ms=1795614000000,growth_bytes=0)
            shared.settle.assert_not_called()

    def test_preserve_metadata_by_inode_without_copy(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder).resolve();source=root/'failed';source.mkdir()
            (source/'x').write_bytes(b'retained')
            before=r.tree_manifest(source)
            r.retain_rename(source,root/'preserved',root/'intent.json')
            self.assertEqual(before,r.tree_manifest(root/'preserved'))
            self.assertFalse(source.exists())
            self.assertFalse(json.loads((root/'intent.json').read_bytes())['deletion'])

    def test_existing_target_and_symlinks_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder).resolve();source=root/'a';source.mkdir();target=root/'b';target.mkdir()
            with self.assertRaises(RuntimeError):r.retain_rename(source,target,root/'intent.json')
            (source/'link').symlink_to(target)
            with self.assertRaises(RuntimeError):r.tree_manifest(source)

    def test_budget_and_clock_exact(self):
        self.assertEqual(r.PREP,dict(cpu_millis=3600000,read_bytes=55834574848,
            output_bytes=2684354560,requests=20,response_bytes=16777216))
        self.assertEqual(r.PREP_END-r.NOT_BEFORE,3600)
        self.assertEqual(r.FINITE_CAPS['requests'],4000)
        self.assertEqual(r.WHOLE_CAPS['requests'],4500)
        self.assertEqual(r.DEADLINE,1795935908)
        self.assertNotEqual(r.TOKEN,r.WORKER)

    def test_adapter_requires_explicit_context(self):
        with patch.dict('os.environ',{},clear=True),self.assertRaises(RuntimeError):
            with r.financial_adapter():pass

    def test_adapter_exact_only_and_restores_all_functions(self):
        from tools.okx_overnight import f_finish_budget as f,f4cache_authority as cache,f4r_context as c
        caps,stages,permit=f.effective_caps,f.effective_stages,cache.permits_extra_hold
        db=Mock();db.execute.return_value.fetchone.return_value=(1,)
        db.execute.return_value.fetchall.return_value=[(r.WORKER,)]
        body=dict(source_sha256='d'*64)
        kwargs=dict(token=r.TOKEN,stage='F4',kind='PREP',budget=r.PREP,
                    source_sha='d'*64,now_ms=1795614000000)
        with patch.dict('os.environ',{c.KEY:c.PREFREEZE_NAME}),patch.object(r,'authority',return_value=(body,'a'*64)):
            with r.financial_adapter():
                self.assertTrue(cache.permits_extra_hold(db,**kwargs))
                for key,value in [('stage','F3'),('kind','WORKER'),('budget',{}),
                    ('source_sha','b'*64),('now_ms',r.PREP_END*1000)]:
                    with self.subTest(key=key),self.assertRaises(RuntimeError):
                        cache.permits_extra_hold(db,**dict(kwargs,**{key:value}))
                db.execute.return_value.fetchall.return_value=[(r.WORKER,),('other',)]
                with self.assertRaises(RuntimeError):cache.permits_extra_hold(db,**kwargs)
        self.assertIs(f.effective_caps,caps);self.assertIs(f.effective_stages,stages)
        self.assertIs(cache.permits_extra_hold,permit)

    def test_adapter_restores_after_failure(self):
        from tools.okx_overnight import f_finish_budget as f,f4cache_authority as cache,f4r_context as c
        original=(f.effective_caps,f.effective_stages,cache.permits_extra_hold)
        with patch.dict('os.environ',{c.KEY:c.PREFREEZE_NAME}):
            with self.assertRaises(ValueError):
                with r.financial_adapter():raise ValueError('fixture')
        self.assertEqual((f.effective_caps,f.effective_stages,cache.permits_extra_hold),original)


if __name__=='__main__':unittest.main()
