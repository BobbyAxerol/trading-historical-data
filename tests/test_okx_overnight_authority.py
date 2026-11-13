"""Tiny stdlib packet/clock/manifest fixtures; no provider/runtime writes."""
import copy
import unittest
from collectors.okx.catalog import QualificationError
from collectors.okx.nonbook_deadline import effective_deadline
from tools.okx_overnight import authority as a
from tools.okx_overnight import n01 as n


class AuthorityTests(unittest.TestCase):
    def test_docker_nanosecond_utc_works_on_host_python310(self):
        self.assertEqual(n.docker_epoch('2026-11-12T19:11:48.129280697Z'),1794510708.129280)
        for stamp in ('2026-11-12T19:11:48','2026-11-12T19:11:48.xZ'):
            with self.assertRaises(QualificationError):n.docker_epoch(stamp)

    def test_exact_absolute_and_phase_deadlines_do_not_renew(self):
        doc=a.activation_document(inputs={},now=a.ACTIVATED+1)
        self.assertEqual(a.validate_activation(doc,now=a.ACTIVATED+100),a.DEADLINE)
        self.assertLessEqual(doc['deadline_epoch'],a.ACTIVATED+14*3600)
        for now in (a.ACTIVATED-1,a.DEADLINE,float('nan')):
            with self.assertRaises(QualificationError):a.validate_activation(doc,now=now)

    def test_cap_or_approval_change_refused(self):
        doc=a.activation_document(inputs={},now=a.ACTIVATED+1)
        for key,value in (('proposal_sha256','a'*64),('raw_deleted',1),('old_budgets_reset',True),
                          ('deadline_epoch',a.DEADLINE+1),('max_test_exceptions',5)):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                a.validate_activation(dict(doc,**{key:value}),now=a.ACTIVATED+1)

    def test_phase_and_allocation_totals(self):
        self.assertEqual(sum(d['cpu_seconds'] for d in a.CAPS.values()),85800)
        self.assertEqual(sum(d['wall_seconds'] for d in a.CAPS.values()),49500)
        self.assertLessEqual((48+88+.5+32+4+24)*a.GIB,208*a.GIB)

    def test_manifest_delegation_preserves_other_fields(self):
        old={'updated_at':'old','build':{'id':1},'datasets':[
            {'dataset_id':'binance_daily_matrix','audit_sha256':'a'*64,'contract':'old'},
            {'dataset_id':'okx_core_history_v1','index':'b'*64}]}
        current=copy.deepcopy(old);current['updated_at']='new';current['datasets'][0]['audit_sha256']='c'*64
        self.assertEqual(a.manifest_projection(old,current)['current_audit_sha256'],'c'*64)
        for changed in (dict(current,build={'id':2}),dict(current,datasets=current['datasets'][:1])):
            with self.assertRaises(QualificationError):a.manifest_projection(old,changed)
        current['datasets'][1]['index']='d'*64
        with self.assertRaises(QualificationError):a.manifest_projection(old,current)

    def review(self):return dict(final_pins=n.FINAL_PINS.copy(),completed_files=168,prior_cpu_seconds_charged=16480)

    def test_n01_keeps_old_binding_and_costs(self):
        doc=n.amendment(activation_sha256='a'*64,review=self.review(),overhead_cpu_seconds=240)
        end=effective_deadline(1794468479.2531164,doc,packet_sha256=n.PINS['registration.json'],
            inventory_sha256=n.INVENTORY,now=a.ACTIVATED+10)
        self.assertEqual(end,a.ACTIVATED+28800)
        self.assertEqual(doc['prior_cpu_seconds_charged'],16720)
        self.assertEqual(doc['total_cpu_seconds'],60000)
        self.assertEqual(doc['total_get'],600)
        self.assertFalse(doc['old_budgets_reset'])

    def test_unknown_terminal_or_forged_budget_refused(self):
        for field,value in (('completed_files',169),('prior_cpu_seconds_charged',0),('final_pins',{})):
            with self.subTest(field=field),self.assertRaises(QualificationError):
                n.amendment(activation_sha256='a'*64,review=dict(self.review(),**{field:value}),overhead_cpu_seconds=0)
        doc=n.amendment(activation_sha256='a'*64,review=self.review(),overhead_cpu_seconds=0)
        with self.assertRaises(QualificationError):
            n.validate_amendment(1794468479.2531164,dict(doc,total_output_bytes=49*a.GIB),
                packet_sha256=n.PINS['registration.json'],inventory_sha256=n.INVENTORY,now=a.ACTIVATED+1)


if __name__=='__main__':unittest.main()
