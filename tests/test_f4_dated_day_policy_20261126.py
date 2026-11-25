"""Tiny pure/generated-SQLite fixtures. No runtime DB, network or container."""
from copy import deepcopy
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools import f4_dated_day_policy_20261126 as p


class DatedPolicy(unittest.TestCase):
    def args(self):
        return dict(base=dict(p.ORDINARY), now_ms=p.START_MS+1000,
                    terms=p.approved_terms(), finite_worker_token=p.WORKER,
                    financial_source_zip_sha256=p.ORIGINAL_ZIP,
                    manifest_sha256=p.MANIFEST)

    def test_all_six_approved_caps(self):
        self.assertEqual(p.select_caps(**self.args()), p.EXCEPTION)
        self.assertEqual(p.EXCEPTION, dict(requests=4000, response_bytes=2*1024**3,
            cpu_millis=16000000, wall_millis=43200000,
            read_bytes=256*1024**3, output_bytes=12*1024**3))

    def test_exact_utc_window_both_boundaries(self):
        for stamp, want in [(p.START_MS-1,p.ORDINARY), (p.START_MS,p.EXCEPTION),
                (p.START_MS+p.DAY,p.EXCEPTION), (p.END_MS-1,p.EXCEPTION),
                (p.END_MS,p.ORDINARY), (p.END_MS+p.DAY,p.ORDINARY)]:
            with self.subTest(stamp=stamp):
                self.assertEqual(p.select_caps(**dict(self.args(),now_ms=stamp)), want)

    def test_missing_witness_is_not_automatic_authority(self):
        self.assertEqual(p.select_caps(**dict(self.args(),terms=None)),p.ORDINARY)

    def test_commissioning_done_reverts_ordinary(self):
        self.assertEqual(p.select_caps(**dict(self.args(),commissioning_complete=True)),p.ORDINARY)

    def test_original_bindings_cannot_be_repinned(self):
        for field in ('finite_worker_token','financial_source_zip_sha256','manifest_sha256'):
            with self.subTest(field=field),self.assertRaises(ValueError):
                p.select_caps(**dict(self.args(),**{field:'a'*64}))

    def test_no_unknown_missing_or_changed_terms(self):
        terms=p.approved_terms()
        variants=[dict(terms,new_flag=True),dict(terms,utc_end_ms=p.END_MS+p.DAY),
                  dict(terms,first_epoch=terms['first_epoch']+1),dict(terms,reset_old_costs=True)]
        missing=dict(terms);del missing['hard_end_epoch'];variants.append(missing)
        for value in variants:
            with self.subTest(value=value),self.assertRaises(ValueError):
                p.select_caps(**dict(self.args(),terms=value))

    def test_every_cap_is_exact_not_caller_configurable(self):
        for key in p.EXCEPTION:
            terms=p.approved_terms();terms['dated_caps'][key]+=1
            with self.subTest(key=key),self.assertRaises(ValueError):
                p.select_caps(**dict(self.args(),terms=terms))

    def test_no_bool_integer_or_type_coercion(self):
        for stamp in (True,False,1.0,'1795564800000',-1):
            with self.subTest(stamp=stamp),self.assertRaises(ValueError):
                p.select_caps(**dict(self.args(),now_ms=stamp))
        terms=p.approved_terms();terms['reset_old_costs']=0
        with self.assertRaises(ValueError):p.select_caps(**dict(self.args(),terms=terms))
        with self.assertRaises(ValueError):
            p.select_caps(**dict(self.args(),commissioning_complete=1))

    def test_ordinary_policy_is_not_globally_raised(self):
        for key in p.ORDINARY:
            base=dict(p.ORDINARY);base[key]+=1
            with self.subTest(key=key),self.assertRaises(ValueError):
                p.select_caps(**dict(self.args(),base=base))

    def test_corrupt_expired_terms_still_refuse(self):
        terms=p.approved_terms();terms['reset_packet_caps']=True
        with self.assertRaises(ValueError):
            p.select_caps(**dict(self.args(),terms=terms,now_ms=p.END_MS))

    def test_no_input_or_return_alias_mutation(self):
        args=self.args();before=deepcopy(args);caps=p.select_caps(**args)
        caps['requests']=999999
        self.assertEqual(args,before)
        self.assertEqual(p.select_caps(**args),p.EXCEPTION)

    def test_existing_costs_must_be_added_not_replaced(self):
        caps=p.select_caps(**self.args())
        charged=dict.fromkeys(caps,0)
        charged.update(cpu_millis=2819070,read_bytes=46380418160,
                       output_bytes=2332033024,requests=40,response_bytes=198781,
                       wall_millis=8179461)
        canary=dict(requests=1350,response_bytes=428606790,cpu_millis=2619070,
            wall_millis=8134204,read_bytes=46246200432,output_bytes=2264924160)
        before=dict(charged)
        self.assertFalse(all(charged[k]+canary[k]<=p.ORDINARY[k] for k in caps))
        self.assertTrue(all(charged[k]+canary[k]<=caps[k] for k in caps))
        self.assertEqual(charged,before)


class LedgerIntegrationFixture(unittest.TestCase):
    def test_real_ledger_preserves_full_old_cost_and_refuses_host_only_override(self):
        # The hook below is TEST-ONLY. It demonstrates why raising just the
        # host forecast cannot change a frozen worker's DailyLedger admission.
        from tools.okx_overnight import n04_budget as d
        from collectors.okx.catalog import QualificationError
        with patch.dict(os.environ,{'PRIMUS_HMD_F4_CONTEXT':''}),tempfile.TemporaryDirectory() as tmp:
            stamp=p.START_MS+3600000
            with d.DailyLedger(Path(tmp)/'fixture.sqlite',binding='a'*64,
                    policy_digest='b'*64,now_ms=stamp) as ledger:
                old=d.costs(cpu_millis=2619070,read_bytes=46246200432,
                    output_bytes=2264924160,wall_millis=8134204)
                work=ledger.reserve(kind='work',cycle='c'*64,item='d'*64,
                    limits=old,now_ms=stamp+1)
                ledger.settle(work['token'],actual=old,growth_bytes=0,now_ms=stamp+2)
                before=tuple(ledger.db.execute('SELECT * FROM reservations').fetchone())
                with self.assertRaises(QualificationError):
                    ledger.reserve(kind='work',cycle='e'*64,item='f'*64,
                        limits=old,now_ms=stamp+3)
                self.assertEqual(ledger.db.execute('SELECT count(*) FROM reservations').fetchone()[0],1)
                def proposed_test_only_caps(db,now_ms):
                    return p.select_caps(base=d.CAPS,now_ms=now_ms,terms=p.approved_terms(),
                        finite_worker_token=p.WORKER,financial_source_zip_sha256=p.ORIGINAL_ZIP,
                        manifest_sha256=p.MANIFEST)
                with patch.object(d,'effective_caps',side_effect=proposed_test_only_caps):
                    ledger.reserve(kind='work',cycle='e'*64,item='f'*64,limits=old,now_ms=stamp+4)
                    lease=ledger.reserve(kind='get',cycle='1'*64,item='2'*64,
                        limits=d.costs(requests=1,response_bytes=100),now_ms=stamp+1015)
                    self.assertEqual(lease['limits']['requests'],1)
                rows=ledger.db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
                self.assertEqual(tuple(rows[0]),before)
                self.assertEqual(len(rows),3)
                self.assertEqual(d.CAPS,p.ORDINARY)


if __name__=='__main__':
    unittest.main()
