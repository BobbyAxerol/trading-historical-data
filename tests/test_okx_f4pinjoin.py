"""Generated integration/authority fixtures, not actual qualification."""
from copy import deepcopy
import hashlib
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4pinjoin_authority as a,f4r_context as ctx
from tools.okx_overnight import f_finish_budget as f,f4_production18_costs as c
from tools.okx_overnight import f_finish_f4_whole_fit as fit,f4full_measure as density
from tests.test_okx_f4_production18_costs import generated


class PinJoinTests(unittest.TestCase):
    def body(self):return dict(deepcopy(a.expected()),source_sha256='a'*64,
        parent_authority_sha256='b'*64,retained_sha256='c'*64)

    def test_exact_context_original_clock_and_unused_market_token(self):
        with patch.dict(os.environ,{ctx.KEY:ctx.PINJOIN_NAME}):
            value=ctx.context()
            self.assertIs(ctx.authority_module(value['name']),a)
            self.assertEqual(value['native_pair'],('native-90-2g','native-91-1g'))
            self.assertEqual((value['first'],value['prep_end'],value['deadline']),
                (1795331851,1795356000,1795417200))
            self.assertEqual(value['worker_token'],a.parent.WORKER_TOKEN)
        self.assertNotEqual(a.TOKEN,a.parent.TOKEN)
        self.assertEqual(a.remaining(0),5880)

    def test_retained_failed_prep_not_refunded_or_double_charged(self):
        for key in f.costs():
            self.assertEqual(a.RETAINED[key]+a.NEW[key],a.parent.RETAINED[key]+a.INCLUSIVE[key])
            self.assertEqual(a.PRICING_PREP[key],a.PREP[key])
        self.assertEqual(a.NEW['requests'],3180)
        self.assertEqual(a.RETAINED['requests'],111)
        self.assertEqual(a.RETAINED['response_bytes'],562357)
        for baseline,caps in ((a.RETAINED,a.FINITE_CAPS),(a.RETAINED_STAGE,
                dict(zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP))),
                (a.RETAINED_WHOLE,a.WHOLE_CAPS)):
            self.assertTrue(all(baseline[k]+a.NEW[k]<=v for k,v in caps.items()))

    def test_no_other_context_authority_or_cap_routing(self):
        with sqlite3.connect(':memory:') as db:
            for name in ('',ctx.COMMISSION_NAME,ctx.COMMISSION_REQUAL_NAME,ctx.GAP_NAME):
                with patch.dict(os.environ,{ctx.KEY:name}),patch.object(a,'exists') as lookup:
                    caps=dict(a.parent.FINITE_CAPS);stages={'F4':a.parent.STAGE_CAP}
                    self.assertIs(a.effective_caps(db,caps),caps)
                    self.assertIs(a.effective_stages(db,stages),stages)
                    self.assertFalse(a.permits_successor(db,token=a.WORKER_TOKEN,
                        stage='F4',kind='WORKER',previous=a.OLD_HISTORY))
                    lookup.assert_not_called()
                    with self.assertRaisesRegex(Exception,'EXPLICIT_CONTEXT'):a.authority(db)

    def test_card_rejects_changed_caps_clocks_or_unapproved_fields(self):
        a.validate(self.body())
        for key in ('first_epoch','prep_end_epoch','deadline_epoch','max_actual_starts'):
            body=self.body();body[key]+=1
            with self.assertRaises(Exception):a.validate(body)
        body=self.body();body['remaining_grant']['requests']+=1
        with self.assertRaises(Exception):a.validate(body)

    def test_closed_original_prep_requires_full_actual_and_failure(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token,stage,kind,state,fault,reserved,actual,gets,response)')
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?)',(a.parent.TOKEN,'F4','PREP',
                'FAILED','COMMISSIONING_PREPARATION_FAILED_RETAINED',json.dumps(a.parent.PREP),
                json.dumps(a.OLD_ACTUAL),20,99464))
            a.closed_prep(db)
            db.execute("UPDATE reservations SET state='PASS'")
            with self.assertRaises(Exception):a.closed_prep(db)

    def test_append_only_install_retains_reservations_and_no_clock_reset(self):
        card=b'generated';pin=hashlib.sha256(card).hexdigest()
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{ctx.KEY:ctx.PINJOIN_NAME}):
            db.execute('CREATE TABLE reservations(token,state)')
            db.execute('INSERT INTO reservations VALUES(?,?)',(a.parent.TOKEN,'FAILED'))
            old=db.execute('SELECT * FROM reservations').fetchall()
            with patch.object(a,'PROPOSAL',pin),patch.object(a.parent,'authority',return_value=({},'a'*64)),\
                    patch.object(a.requal,'authenticate',return_value=({},'b'*64)),\
                    patch.object(a,'closed_prep'),patch.object(f,'_meta'),\
                    patch.object(f,'_totals',side_effect=lambda db,stage=None:a.RETAINED_STAGE if stage else a.RETAINED):
                receipt=a.install(db,proposal_raw=card,source_sha256='a'*64,retained_sha256='c'*64,
                    now_ms=(a.PREP_END-5881)*1000)
                self.assertEqual(a.authority(db)[1],receipt['sha256'])
                self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),old)
                for sql in ('DELETE FROM '+a.TABLE,'UPDATE '+a.TABLE+" SET sha256='wrong'"):
                    with self.assertRaises(sqlite3.IntegrityError):db.execute(sql)
                with self.assertRaises(Exception):a.install(db,proposal_raw=card,source_sha256='a'*64,
                    retained_sha256='c'*64,now_ms=(a.PREP_END-5880)*1000)

    def test_hot_deadline_checks_exact_record_without_recursive_full_scan(self):
        body=self.body();raw=f.encoded(body).decode();pin=hashlib.sha256(raw.encode()).hexdigest()
        a._DEADLINE_WITNESSES.clear()
        try:
            with sqlite3.connect(':memory:') as db,patch.dict(os.environ,{ctx.KEY:ctx.PINJOIN_NAME}),\
                    patch.object(a.parent,'authenticated_deadline'),patch.object(a,'authority') as authenticate,\
                    patch.object(a.time,'monotonic',return_value=100) as clock:
                db.execute('CREATE TABLE '+a.TABLE+'(body,sha256)')
                db.execute('INSERT INTO '+a.TABLE+' VALUES(?,?)',(raw,pin))
                for _ in range(1000):self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
                authenticate.assert_called_once()
                clock.return_value=115;a.authenticated_deadline(db);self.assertEqual(authenticate.call_count,2)
                db.execute('UPDATE '+a.TABLE+" SET sha256='wrong'")
                with self.assertRaises(Exception):a.authenticated_deadline(db)
        finally:a._DEADLINE_WITNESSES.clear()

    def integration(self):
        names=('f4_production18_bounds','f4_production18_phase','f4_production18_wire_wall')
        files={name:'a'*64 for base in names for name in
            ('tools/okx_overnight/'+base+'.py','tests/test_okx_'+base+'.py')}
        files.update({'tools/okx_overnight/n04_wire.py':'a'*64,
            'tools/okx_overnight/f_finish_f4_venue.py':'a'*64,
            'tests/test_okx_overnight_n04_wire.py':'a'*64})
        cfg=dict(manifest_sha256=c.packet.MANIFEST,source_zip_sha256='a'*64)
        with patch.object(c.packet,'CONTEXT',dict(name=ctx.PINJOIN_NAME)),\
                patch.object(c,'_native',return_value=(generated(),'a'*64,files)),\
                patch.object(c,'_original_manifest',return_value=c.packet.MANIFEST),\
                patch.object(c,'_old',return_value=(dict(payload=dict(measured=[])),dict(wall_seconds=1))),\
                patch.object(density,'require_pair',return_value='b'*64) as pair,\
                patch.object(density,'qualified_old_bound',return_value=dict(cpu_millis=240000,
                    read_bytes=6*f.GIB,wall_millis=240000)):
            result=c.build(cfg);c.authenticate_pins(cfg,result['pins'])
            self.assertGreaterEqual(pair.call_count,2)
            self.assertNotEqual(result['pins']['old_density_sha256'],result['pins']['matching_full_density_sha256'])
            self.assertEqual(result['terms']['old_six_family_metadata']['evidence_sha256'],'b'*64)
            remaining=f.costs(cpu_millis=10**9,read_bytes=10**15,output_bytes=10**15,
                requests=10**9,response_bytes=10**15)
            report=fit.screen(terms=result['terms'],pins=result['pins'],scope=fit.SCOPE,
                f4_remaining=remaining,whole_remaining=remaining,
                daily_remaining=dict(remaining,wall_millis=10**12),available_wall_millis=10**12,
                temp_cap_bytes=64*f.GIB)
            fit.require_fit(report)
            bad=deepcopy(result['pins']);bad['matching_full_density_sha256']='c'*64
            with self.assertRaisesRegex(Exception,'SAME_SOURCE_MATCHING'):c.authenticate_pins(cfg,bad)
            bad=deepcopy(result['pins']);del bad['matching_full_density_sha256']
            with self.assertRaisesRegex(Exception,'SIX_PINS'):c.authenticate_pins(cfg,bad)
            return report

    def test_real_producer_auth_screen_recompute_join(self):
        self.integration()

    def test_recompute_rejects_modified_integration_report(self):
        value=self.integration();value['terms']['old_six_family_metadata']['cost']['cpu_millis']-=1
        with self.assertRaises(Exception):fit.require_fit(value)


if __name__=='__main__':unittest.main()
