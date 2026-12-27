"""Generated clock-successor fixtures; not native or commissioning evidence."""
from copy import deepcopy
import hashlib
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4clock_authority as a,f4r_context as c
from tools.okx_overnight import f_finish_budget as f


class ClockSuccessorTests(unittest.TestCase):
    def body(self):
        return dict(deepcopy(a.expected()),source_sha256='a'*64,
            parent_authority_sha256='b'*64,retained_sha256='c'*64)

    def test_explicit_two_candidates_same_authority_and_fixed_clock(self):
        for name,pair in ((c.CLOCK_NAME,('native-92-2g','native-93-1g')),
                (c.CLOCK_CORRECTED_NAME,('native-94-2g','native-95-1g'))):
            with patch.dict(os.environ,{c.KEY:name}):
                ctx=c.context()
                self.assertIs(c.authority_module(name),a)
                self.assertEqual(ctx['native_pair'],pair)
                self.assertEqual((ctx['first'],ctx['prep_end'],ctx['deadline']),
                    (1795331851,1795366800,1795417200))
                self.assertEqual(ctx['worker_token'],a.parent.WORKER_TOKEN)
        self.assertEqual(a.remaining(0),11760)
        self.assertEqual(a.PREP_END-11760,1795355040)
        self.assertEqual(a.expected()['retired_native_numbers'],[91])

    def test_all_prior_debits_and_new_inclusive_maximum(self):
        self.assertEqual(a.ALL_OLD['cpu_millis'],7000000)
        self.assertEqual(a.ALL_OLD['read_bytes'],112*f.GIB)
        self.assertEqual(a.ALL_OLD['output_bytes'],4*f.GIB)
        self.assertEqual(a.NEW,f.costs(cpu_millis=16500000,read_bytes=288*f.GIB,
            output_bytes=14*f.GIB,requests=3180,response_bytes=2147384184))
        for k in f.costs():
            self.assertEqual(a.RETAINED[k]+a.NEW[k],a.parent.parent.RETAINED[k]+a.INCLUSIVE[k])
        for baseline,caps in ((a.RETAINED,a.FINITE_CAPS),(a.RETAINED_STAGE,
                dict(zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP))),
                (a.RETAINED_WHOLE,a.WHOLE_CAPS)):
            self.assertTrue(all(baseline[k]+a.NEW[k]<=v for k,v in caps.items()))

    def test_exact_card_clock_start_and_correction_limits(self):
        a.validate(self.body())
        for key in ('prep_end_epoch','deadline_epoch','max_actual_starts','max_prep_corrections',
                'max_native_starts','max_matching_starts','max_create_only'):
            body=self.body();body[key]+=1
            with self.assertRaises(Exception):a.validate(body)
        body=self.body();body['clock_amendment_sha256']='d'*64
        with self.assertRaises(Exception):a.validate(body)

    def test_default_and_other_contexts_cannot_gain_authority(self):
        with sqlite3.connect(':memory:') as db:
            for name in ('',c.PINJOIN_NAME,c.COMMISSION_NAME,c.GAP_NAME):
                with patch.dict(os.environ,{c.KEY:name}),patch.object(a,'exists') as lookup:
                    previous=dict(a.parent.parent.FINITE_CAPS)
                    self.assertIs(a.effective_caps(db,previous),previous)
                    self.assertFalse(a.permits_successor(db,token=a.WORKER_TOKEN,
                        stage='F4',kind='WORKER',previous=a.OLD_HISTORY))
                    lookup.assert_not_called()
                    with self.assertRaisesRegex(Exception,'EXPLICIT_CONTEXT'):a.authority(db)

    def test_new_context_alone_does_not_extend_an_empty_ledger(self):
        with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.CLOCK_NAME}):
            self.assertEqual(f.effective_deadline(db),f.DEADLINE)
            self.assertEqual(c.finite_clock_limit(),a.DEADLINE)
            self.assertEqual(db.execute('SELECT count(*) FROM sqlite_master').fetchone()[0],0)

    def test_full_maximum_required_before_first_append(self):
        card=b'generated';amend=b'generated amendment'
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.CLOCK_NAME}),\
                patch.object(a,'PROPOSAL',hashlib.sha256(card).hexdigest()),\
                patch.object(a,'AMEND_SHA',hashlib.sha256(amend).hexdigest()),\
                patch.object(a,'predecessor',return_value='b'*64),patch.object(f,'_meta'),\
                patch.object(f,'_totals',side_effect=lambda db,stage=None:a.RETAINED_STAGE if stage else a.RETAINED):
            db.execute('CREATE TABLE reservations(token,state)')
            db.execute('INSERT INTO reservations VALUES(?,?)',(a.parent.TOKEN,'FAILED'))
            previous=db.execute('SELECT * FROM reservations').fetchall()
            with self.assertRaisesRegex(Exception,'11760'):
                a.install(db,proposal_raw=card,amendment_raw=amend,source_sha256='a'*64,
                    retained_sha256='c'*64,now_ms=(a.PREP_END-11760)*1000)
            receipt=a.install(db,proposal_raw=card,amendment_raw=amend,source_sha256='a'*64,
                retained_sha256='c'*64,now_ms=(a.PREP_END-11761)*1000)
            self.assertEqual(a.authority(db)[1],receipt['sha256'])
            self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),previous)
            for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='wrong'"):
                with self.assertRaises(sqlite3.IntegrityError):db.execute(sql)

    def test_hot_witness_does_not_cache_clock_or_changed_authority(self):
        body=self.body();raw=f.encoded(body).decode();pin=hashlib.sha256(raw.encode()).hexdigest()
        a._DEADLINE_WITNESSES.clear()
        try:
            with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{c.KEY:c.CLOCK_NAME}),\
                    patch.object(a.parent.parent,'authenticated_deadline'),\
                    patch.object(a,'authority') as auth,patch.object(a.time,'monotonic',return_value=100) as clock:
                db.execute('CREATE TABLE '+a.TABLE+'(body,sha256)')
                db.execute('INSERT INTO '+a.TABLE+' VALUES(?,?)',(raw,pin))
                for _ in range(100):self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
                auth.assert_called_once()
                clock.return_value=115;a.authenticated_deadline(db)
                self.assertEqual(auth.call_count,2)
                db.execute('UPDATE '+a.TABLE+" SET sha256='wrong'")
                with self.assertRaises(Exception):a.authenticated_deadline(db)
        finally:a._DEADLINE_WITNESSES.clear()

    def test_conditional_renewal_preserves_original_network(self):
        self.assertEqual(a.RETAINED['requests'],111)
        self.assertEqual(a.RETAINED['response_bytes'],562357)
        self.assertEqual(a.PREP['requests'],20)
        self.assertEqual(a.expected()['max_finite_market_starts'],2)
        self.assertFalse(a.expected()['market_retry'])
        self.assertFalse(a.expected()['old_costs_reset'])


if __name__=='__main__':unittest.main()
