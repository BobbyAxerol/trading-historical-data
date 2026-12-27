"""Generated clock/accounting/contract fixtures, not native or commissioning evidence."""
from contextlib import ExitStack
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4rewindow as a,f4rewindow_control as control
from tools.okx_overnight import f4r_context as c,f_finish_budget as f,f4producer_contract as p
from tests import test_okx_f4producer_contract as old_tests


class RewindowTests(unittest.TestCase):
    def fixture(self):
        old=old_tests.ProducerContractTests();self.addCleanup(old.doCleanups)
        db=old.fixture();receipt=old.install(db)
        stack=ExitStack();self.addCleanup(stack.close)
        stack.enter_context(patch.object(p,'PROPOSAL',receipt['authority']['proposal_sha256']))
        with patch.object(f,'effective_caps',return_value=p.FINITE_CAPS),patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=p.STAGE_CAP)):
            f.reserve(db,binding=p.BINDING,token=p.EXTRA_TOKEN,stage='F4',kind='PREP',source_sha='b'*64,
                budget=p.EXTRA,now_ms=1795434000001)
        stack.enter_context(patch.dict(os.environ,{c.KEY:c.REWINDOW_NAME}))
        a._DEADLINE_WITNESSES.clear();self.addCleanup(a._DEADLINE_WITNESSES.clear)
        return db

    def install(self,db):
        with patch.object(a,'PROPOSAL',hashlib.sha256(b'card').hexdigest()):
            receipt=a.install(db,proposal_raw=b'card',source_commit='a'*40,source_sha256='b'*64,
                retained_sha256='c'*64,now_ms=a.PREPARATION_FIRST*1000+1)
        return receipt

    def test_exact_context_root_pair_and_new_clock_without_old_reset(self):
        for context,pair in ((c.REWINDOW_NAME,('native-104-2g','native-105-1g')),
                (c.REWINDOW_CORRECTED_NAME,('native-106-2g','native-107-1g'))):
            with patch.dict(os.environ,{c.KEY:context}):
                self.assertIs(c.authority_module(context),a);value=c.context()
                self.assertEqual(value['native_pair'],pair)
                self.assertEqual(value['token'],p.TOKEN)
                self.assertEqual((value['prep_end'],value['deadline']),(1795518000,1795561200))
                self.assertEqual(value['first'],1795331851)

    def test_clock_full_eight_hours_and_fixed_boundary(self):
        a.clock(a.PREPARATION_FIRST,initial=True)
        for value in (a.PREP_END-28800,a.PREP_END,a.FIRST-1):
            with self.assertRaises(Exception):a.clock(value,initial=True)
        self.assertEqual(a.remaining(0),22680)
        self.assertLess(a.DEADLINE,20782*86400)

    def test_complete_plan_includes_all_old_and_both_candidates(self):
        value=a.plan();old=value['old_plan']
        for key,row in old['actions'].items():self.assertEqual(value['actions'][key],row)
        self.assertEqual(value['full_upper_total'],dict(cpu_millis=15080000,read_bytes=255684771840,output_bytes=6643777536))
        self.assertEqual(a.PRICING_PREP,dict(p.PRICING_PREP,cpu_millis=16000000,read_bytes=288*f.GIB,output_bytes=8*f.GIB))
        new=[v for k,v in value['actions'].items() if k.startswith('rewindow')]
        self.assertEqual(sum(v['wall_seconds'] for v in new),22680)
        self.assertEqual(sum(v['cpu_millis'] for v in new),7140000)
        for key in ('INCLUSIVE','FINITE_CAPS','WHOLE_CAPS'):
            self.assertEqual({k:getattr(a,key)[k]-getattr(p,key)[k] for k in a.EXTRA},a.EXTRA)
        self.assertEqual(a.EXTRA['requests'],0);self.assertEqual(a.EXTRA['response_bytes'],0)

    def test_immutable_install_does_not_mutate_original_financial_rows(self):
        db=self.fixture();before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        receipt=self.install(db)
        with patch.object(a,'PROPOSAL',receipt['authority']['proposal_sha256']):
            self.assertEqual(a.authority(db)[1],receipt['sha256'])
            self.assertEqual(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),before)
            with self.assertRaisesRegex(Exception,'NO_REPEAT'):self.install(db)
            self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
        for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET body='{}'"):
            with self.assertRaises(Exception):db.execute(sql)

    def test_original_api_only_exact_third_hold_no_extra_network(self):
        db=self.fixture();receipt=self.install(db)
        with patch.object(a,'PROPOSAL',receipt['authority']['proposal_sha256']),\
                patch.object(f,'effective_caps',return_value=a.FINITE_CAPS),\
                patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=a.STAGE_CAP)):
            args=dict(binding=a.BINDING,stage='F4',kind='PREP',source_sha='b'*64,now_ms=a.PREPARATION_FIRST*1000+2)
            for token,budget in (('f'*64,a.EXTRA),(a.EXTRA_TOKEN,dict(a.EXTRA,requests=1))):
                with self.assertRaises(Exception):f.reserve(db,token=token,budget=budget,**args)
            f.reserve(db,token=a.EXTRA_TOKEN,budget=a.EXTRA,**args)
            a.pending(db,now_ms=args['now_ms']+1)
            with self.assertRaises(Exception):f.reserve(db,token=a.EXTRA_TOKEN,budget=a.EXTRA,**args)
            db.execute('UPDATE reservations SET gets=1 WHERE token=?',(a.EXTRA_TOKEN,))
            with self.assertRaisesRegex(Exception,'ADDITIONAL_NETWORK'):a.pending(db,now_ms=args['now_ms']+2)

    def test_old_context_cannot_adopt_new_clock(self):
        db=self.fixture();receipt=self.install(db)
        with patch.object(a,'PROPOSAL',receipt['authority']['proposal_sha256']),patch.dict(os.environ,{c.KEY:c.PRODUCER_NAME}):
            with self.assertRaisesRegex(Exception,'EXPLICIT_CONTEXT'):p.authority(db)

    def test_tampered_deadline_caps_parent_or_counts_rejected(self):
        body=dict(a.expected(),producer_sha256='a'*64,source_commit='b'*40,source_sha256='c'*64,retained_sha256='d'*64)
        a.validate(body)
        for key,value in (('deadline_epoch',a.DEADLINE+1),('new_get_quota',1),('max_actual_starts',43),('first_epoch',a.FIRST+1)):
            bad=deepcopy(body);bad[key]=value
            with self.assertRaises(Exception):a.validate(bad)

    def test_exact_action_parsers_and_order_no_retry(self):
        with patch.dict(os.environ,{c.KEY:c.REWINDOW_NAME}):
            self.assertEqual(control.command('native_a'),('f4_production18_native','run','104','2'))
            self.assertEqual(control.command('freeze_b'),('f4_production18_native','freeze','105','1'))
            self.assertEqual(control.command('renewal'),('f4fit_renewal','run'))
            with tempfile.TemporaryDirectory() as d:
                root=Path(d);(root/'action-plan.json').write_text(json.dumps(a.plan()))
                control.post(root,'freeze_a',now_ms=a.PREPARATION_FIRST*1000)
                with self.assertRaisesRegex(Exception,'NO_RETRY'):control.post(root,'freeze_a',now_ms=a.PREPARATION_FIRST*1000)
                with self.assertRaisesRegex(Exception,'ORDERED_ACTUAL_PASS'):control.post(root,'native_a',now_ms=a.PREPARATION_FIRST*1000)

    def test_new_context_names_and_future_runtime_cli_import_no_io(self):
        import subprocess,sys
        script='''from tools.okx_overnight import f4r_context as c,f4fit_renewal as r,f4_m5_precreate as p,f4now_waiter as w
assert 'rewindow_renewal_20261124' in r.CONFIG
assert c.context()['native_pair'][0]=='native-104-2g'
p.available_name(p.candidate_name(),[])
assert w.a.DEADLINE==1795561200
'''
        subprocess.run([sys.executable,'-B','-c',script],check=True,timeout=10,
            env=dict(os.environ,**{c.KEY:c.REWINDOW_NAME,'PYTHONDONTWRITEBYTECODE':'1'}),
            stdout=subprocess.PIPE,stderr=subprocess.PIPE)

    def test_corrective_same_holds_one_time_and_initial_context_retired(self):
        db=self.fixture();initial=self.install(db)
        with patch.object(a,'PROPOSAL',initial['authority']['proposal_sha256']),\
                patch.object(f,'effective_caps',return_value=a.FINITE_CAPS),\
                patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=a.STAGE_CAP)):
            f.reserve(db,binding=a.BINDING,token=a.EXTRA_TOKEN,stage='F4',kind='PREP',source_sha='b'*64,
                budget=a.EXTRA,now_ms=a.PREPARATION_FIRST*1000+2)
            before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
            args=dict(source_commit='d'*40,source_sha256='e'*64,failed_sha256='f'*64,
                now_ms=a.PREPARATION_FIRST*1000+3)
            # Runtime correction is a fresh process/connection. Do not present
            # the fixture's initial-context cache as if it could auto-repin.
            a._DEADLINE_WITNESSES.clear()
            with patch.dict(os.environ,{c.KEY:c.REWINDOW_CORRECTED_NAME}):
                receipt=a.install_correction(db,**args)
                self.assertEqual(a.authority(db)[1],initial['sha256'])
                self.assertEqual(a.correction(db,parent_sha256=initial['sha256'])[1],receipt['sha256'])
                self.assertEqual(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),before)
                with self.assertRaisesRegex(Exception,'ONLY_ONE_CORRECTION'):a.install_correction(db,**args)
            with self.assertRaisesRegex(Exception,'INITIAL_CONTEXT_RETIRED'):a.authority(db)

    def test_corrective_refuses_network_and_handoff_uses_normal_launcher(self):
        db=self.fixture();initial=self.install(db)
        with patch.object(a,'PROPOSAL',initial['authority']['proposal_sha256']),\
                patch.object(f,'effective_caps',return_value=a.FINITE_CAPS),\
                patch.object(f,'effective_stages',return_value=dict(f.STAGES,F4=a.STAGE_CAP)):
            f.reserve(db,binding=a.BINDING,token=a.EXTRA_TOKEN,stage='F4',kind='PREP',source_sha='b'*64,
                budget=a.EXTRA,now_ms=a.PREPARATION_FIRST*1000+2)
            db.execute('UPDATE reservations SET gets=1 WHERE token=?',(a.TOKEN,))
            with patch.dict(os.environ,{c.KEY:c.REWINDOW_CORRECTED_NAME}):
                with self.assertRaisesRegex(Exception,'AFTER_NETWORK'):
                    a.install_correction(db,source_commit='a'*40,source_sha256='b'*64,
                        failed_sha256='c'*64,now_ms=a.PREPARATION_FIRST*1000+3)
        with patch.object(control,'memory_screen') as screen,patch.object(control.signal,'alarm'),\
                patch.object(control.resource,'setrlimit'),patch.object(control.os,'execv') as execute:
            control.memory_handoff('native_b')
            screen.assert_called_once_with('native_b',handoff=True)
            self.assertEqual(execute.call_args.args[0],'/usr/local/bin/primus-build')
            self.assertEqual(execute.call_args.args[1][-1],'native_b')


if __name__=='__main__':unittest.main()
