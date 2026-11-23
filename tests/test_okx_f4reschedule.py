"""Generated reschedule fixtures; never runtime admission or native evidence."""
import hashlib
import json
import os
import sqlite3
import unittest
from copy import deepcopy
from unittest.mock import patch
from tools.okx_overnight import f4r_context as c,f4reschedule_authority as a
from tools.okx_overnight import f4clock_authority as old,f_finish_budget as f


class RescheduleTests(unittest.TestCase):
    def body(self):
        return dict(deepcopy(a.expected()),source_sha256='a'*64,
            parent_authority_sha256='b'*64,retained_sha256='c'*64)

    def test_explicit_context_clocks_and_same_unused_start_pool(self):
        for name,pair in ((c.RESCHEDULE_NAME,('native-92-2g','native-93-1g')),
                (c.RESCHEDULE_CORRECTED_NAME,('native-94-2g','native-95-1g'))):
            with patch.dict(os.environ,{c.KEY:name}):
                self.assertIs(c.authority_module(name),a)
                self.assertEqual(c.context()['native_pair'],pair)
                self.assertEqual((c.context()['first'],c.context()['prep_end'],c.context()['deadline']),
                    (1795331851,1795446000,1795503600))
                self.assertFalse(old.selected())
        self.assertEqual(a.PREP_END-a.remaining(0),1795434240)
        self.assertEqual(a.WORKER_TOKEN,old.WORKER_TOKEN)
        self.assertNotEqual(a.TOKEN,old.TOKEN)

    def test_all_financial_caps_and_original_debits_unchanged(self):
        for key in ('FIRST','PREP','NEW','INCLUSIVE','RETAINED','RETAINED_STAGE',
                'RETAINED_WHOLE','FINITE_CAPS','STAGE_CAP','WHOLE_CAPS','OLD_HISTORY'):
            self.assertEqual(getattr(a,key),getattr(old,key))
        self.assertEqual(set(a.DATED_CAPS),{20780,20781})
        self.assertEqual(a.DAY_CAPS,old.DAY_CAPS)

    def test_exact_new_witness_not_old_clock_or_implicit_pin(self):
        a.validate(self.body())
        for key in ('first_epoch','prep_end_epoch','deadline_epoch','max_actual_starts'):
            bad=self.body();bad[key]+=1
            with self.assertRaises(Exception):a.validate(bad)
        for key,value in (('manifest_sha256',old.MANIFEST),('proposal_sha256',old.PROPOSAL),
                ('daily_audit_handoff','latest')):
            bad=self.body();bad[key]=value
            with self.assertRaises(Exception):a.validate(bad)

    def test_no_authority_without_explicit_context_and_witness(self):
        with sqlite3.connect(':memory:') as db:
            for name in ('',c.CLOCK_NAME,c.PINJOIN_NAME):
                with patch.dict(os.environ,{c.KEY:name}):
                    with self.assertRaises(Exception):a.authority(db)
            with patch.dict(os.environ,{c.KEY:c.RESCHEDULE_NAME}):
                self.assertEqual(f.effective_deadline(db),f.DEADLINE)

    def test_install_rejects_consumed_old_clock_and_exact_admission_cutoff(self):
        card,amend=b'generated card',b'generated amendment'
        with sqlite3.connect(':memory:',isolation_level=None) as db,\
                patch.dict(os.environ,{c.KEY:c.RESCHEDULE_NAME}),\
                patch.object(a,'PROPOSAL',hashlib.sha256(card).hexdigest()),\
                patch.object(a,'AMEND_SHA',hashlib.sha256(amend).hexdigest()),\
                patch.object(a,'predecessor',return_value='b'*64),\
                patch.object(f,'_meta',return_value=('binding','policy',0,None,0,None)) as meta,\
                patch.object(f,'_totals',side_effect=lambda db,stage=None:a.RETAINED_STAGE if stage else a.RETAINED):
            db.execute('CREATE TABLE reservations(token,state)')
            args=dict(proposal_raw=card,amendment_raw=amend,source_sha256='a'*64,retained_sha256='c'*64)
            with self.assertRaisesRegex(Exception,'11760'):
                a.install(db,now_ms=(a.PREP_END-11760)*1000,**args)
            db.execute('INSERT INTO reservations VALUES(?,?)',(old.TOKEN,'FAILED'))
            with self.assertRaisesRegex(Exception,'NEVER_ADMITTED'):
                a.install(db,now_ms=(a.PREP_END-11761)*1000,**args)
            db.execute('DELETE FROM reservations')
            result=a.install(db,now_ms=(a.PREP_END-11761)*1000,**args)
            self.assertEqual(a.authority(db)[1],result['sha256'])
            meta.assert_called_with(db,a.BINDING,(a.PREP_END-11761)*1000,active=False)
            with self.assertRaises(sqlite3.IntegrityError):db.execute('DELETE FROM '+a.TABLE)

    def test_new_producer_paths_are_isolated_in_fresh_import(self):
        import subprocess,sys
        script='''from tools.okx_overnight import f4r_context as c
from tools.okx_overnight import f4_production18_native as n,f4full_measure as m
from tools.okx_overnight import f4fit_renewal as r,f4now_day as day
assert n.folder_for(92,2).name=='native-92-2g'
assert n.DOC=='OKX_F4_STAGE9_RESCHEDULE_EXECUTION_20261123.md'
assert m.folder().name=='full-density-clock-initial'
assert r.CONFIG=='configs/okx_f4_stage9_reschedule_renewal_20261123.json'
assert day.TABLE=='f4_stage9_reschedule_shared_authority_20261123'
assert c.context()['manifest']==r.a.MANIFEST
'''
        env=dict(os.environ,**{c.KEY:c.RESCHEDULE_NAME,'PYTHONDONTWRITEBYTECODE':'1'})
        subprocess.run([sys.executable,'-B','-c',script],env=env,check=True,timeout=20,
            stdout=subprocess.PIPE,stderr=subprocess.PIPE)


if __name__=='__main__':unittest.main()
