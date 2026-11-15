"""Generated pre-worker recovery/policy fixtures; not original-data acceptance."""
from copy import deepcopy
import hashlib
import json
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import v06_audit_r2 as r
from tools.okx_overnight import v06_audit_runtime as shared


class AuditR2Tests(unittest.TestCase):
    def predecessor(self):
        source = b'generated frozen old R1 source'
        journal = b'line 235, in host_checks\nV06_AUDIT_UNCHANGED_MANIFEST\n'
        old = dict(caps=shared.CAPS, input_pins=shared.INPUT_PINS,
            manifest_sha256=r.OLD_MANIFEST, source_zip_sha256=hashlib.sha256(source).hexdigest(),
            prep_started_epoch=r.PREP_STARTED, hard_deadline_epoch=r.DEADLINE,
            prior_queue=dict(charged_resources=shared.PRIOR), prep_cpu_debit=360,
            controller_cpu_reserve=180, read_debit=1536*r.MIB, output_reserve=32*r.MIB,
            max_starts=1, retries=0)
        unit=dict(Id=r.OLD_NAME+'.service',ActiveState='failed',MainPID='0',
            Result='exit-code',ExecMainStatus='1')
        return old,source,journal,unit,dict(temp_bytes=0,output_bytes=r.MIB)

    def checked(self,old,source,journal,unit,sizes,*,ids=None,started=False):
        raw=encoded(old)
        with patch.object(r,'OLD_REG_PIN',hashlib.sha256(raw).hexdigest()), \
             patch.object(r,'OLD_ZIP_PIN',hashlib.sha256(source).hexdigest()), \
             patch.object(r,'JOURNAL_PIN',hashlib.sha256(journal).hexdigest()):
            return r.validate_predecessor(raw,source,unit,ids or [],started,sizes,journal)

    def test_failed_zero_worker_retains_full_two_generation_costs(self):
        old,source,journal,unit,sizes=self.predecessor()
        result=self.checked(old,source,journal,unit,sizes)
        self.assertEqual(result['worker_starts_consumed'],0)
        self.assertEqual(result['charged_resources'],r.PRIOR)
        self.assertEqual(r.CPU_DEBIT,1620)
        self.assertEqual(r.READ_DEBIT,2304*r.MIB)
        self.assertEqual(r.OUTPUT_RESERVE,48*r.MIB)
        self.assertFalse(result['old_costs_reset'])

    def test_spent_worker_running_queue_or_unknown_failure_cannot_resume(self):
        old,source,journal,unit,sizes=self.predecessor()
        for changes in ({'ActiveState':'active'},{'MainPID':'99'},{'Result':'timeout'},
                        {'ExecMainStatus':'0'},{'Id':'other.service'}):
            with self.subTest(changes=changes),self.assertRaises(QualificationError):
                self.checked(old,source,journal,dict(unit,**changes),sizes)
        for kw in (dict(ids=['a'*64]),dict(started=True)):
            with self.subTest(kw=kw),self.assertRaises(QualificationError):
                self.checked(old,source,journal,unit,sizes,**kw)
        for bad in (b'other failure',b'V06_AUDIT_UNCHANGED_MANIFEST without location'):
            with self.assertRaises(QualificationError):self.checked(old,source,bad,unit,sizes)

    def test_clock_cap_cost_or_old_pin_drift_rejected_not_refunded(self):
        old,source,journal,unit,sizes=self.predecessor()
        for key,value in [('hard_deadline_epoch',r.DEADLINE+1),('prep_started_epoch',r.PREP_STARTED+1),
                ('manifest_sha256',r.MANIFEST),('prep_cpu_debit',359),('read_debit',r.MIB),
                ('output_reserve',r.MIB),('max_starts',2),('retries',1),
                ('caps',dict(r.CAPS,cpu_seconds=12001))]:
            value_old=dict(old,**{key:value})
            with self.subTest(key=key),self.assertRaises(QualificationError):
                self.checked(value_old,source,journal,unit,sizes)
        for badsize in (dict(sizes,temp_bytes=1),dict(sizes,output_bytes=33*r.MIB)):
            with self.assertRaises(QualificationError):self.checked(old,source,journal,unit,badsize)

    def manifest(self):
        return dict(schema_version=1,status='pass',environment_id='fixture',created_at='fixture',
            source_inventory_reference='fixture',git=dict(commit='fixture',tag='fixture'),
            build={key:'fixture' for key in ('collector_image','python_base_image','python','duckdb','pyarrow')},
            storage=dict(supported_loader_contract_versions=['fixture'],schema_migration_policy='fixture',
                incompatible_reader_policy='fixture'),datasets=[dict(dataset_id=key,
                canonical_schema_version='fixture',partition_layout_version='fixture',
                source_report_reference='fixture',supported_loader_contract_versions=['fixture'],
                release_index_reference=dict(sha256=pin)) for key,pin in r.OKX_INDEX_PINS.items()]
                +[dict(dataset_id='other_'+str(i),canonical_schema_version='fixture',
                    partition_layout_version='fixture',source_report_reference='fixture',
                    supported_loader_contract_versions=['fixture']) for i in range(11)])

    def test_new_baseline_explicit_not_old_diff_claim_or_latest_following(self):
        raw=encoded(self.manifest())
        with patch.object(r,'MANIFEST',hashlib.sha256(raw).hexdigest()):
            result=r.baseline_document(raw)
            self.assertEqual(result['exact_old_new_diff'],'UNKNOWN_OLD_PREIMAGE_UNAVAILABLE')
            self.assertFalse(result['canonical_manifest_modified'])
            self.assertFalse(result['old_registration_modified'])
            with self.assertRaises(QualificationError):r.baseline_document(raw+b' ')
        for mutation in (lambda d:d.update(status='draft'),lambda d:d['datasets'].pop(),
                lambda d:d['datasets'][0]['release_index_reference'].update(sha256='f'*64)):
            doc=self.manifest();mutation(doc);bad=encoded(doc)
            with patch.object(r,'MANIFEST',hashlib.sha256(bad).hexdigest()),self.assertRaises((RuntimeError,QualificationError)):
                r.baseline_document(bad)

    def registration(self):
        return dict(packet=r.PACKET,manifest_sha256=r.MANIFEST,caps=r.CAPS,input_pins=r.INPUT_PINS,
            prep_started_epoch=r.PREP_STARTED,hard_deadline_epoch=r.DEADLINE,prep_cpu_debit=r.PREP_CPU,
            controller_cpu_reserve=r.CONTROLLER_CPU,read_debit=r.READ_DEBIT,output_reserve=r.OUTPUT_RESERVE,
            prior_queue=dict(registration_sha256=r.OLD_REG_PIN,charged_resources=r.PRIOR,worker_starts_consumed=0),
            max_starts=1,retries=0,old_costs_reset=False,consumer_released=False,provider_gets=0,tests=r.TESTS)

    def test_registration_every_worker_uses_new_explicit_full_policy(self):
        reg=self.registration();r.validate_registration(reg)
        for key,value in [('packet',shared.PACKET),('manifest_sha256',r.OLD_MANIFEST),
                ('read_debit',shared.READ_DEBIT),('hard_deadline_epoch',r.DEADLINE+1),
                ('prep_cpu_debit',0),('consumer_released',True),('provider_gets',1),('retries',1)]:
            with self.subTest(key=key),self.assertRaises(QualificationError):
                r.validate_registration(dict(reg,**{key:value}))

    def test_new_module_profile_bindings_bootstrap_never_mutates_old_policy(self):
        from tests import test_okx_v06_source_runtime as fixture
        before=(shared.RUN,shared.NAME,shared.MANIFEST,deepcopy(shared.PRIOR),shared.CPU_DEBIT)
        actual=fixture.SourceRuntimeTests().actual()
        actual['Name']='/'+r.NAME
        actual['Config']['Cmd']=shared.bootstrap(fixture.PIN,fixture.REG,context=r)
        actual['Mounts']=[dict(Type='bind',Source=str(path),Destination=target,RW=not ro)
            for path,target,ro in shared.bindings(context=r)]
        self.assertTrue(shared.actual_profile(actual,dict(source_zip_sha256=fixture.PIN,
            registration_sha256=fixture.REG),fixture.CID,context=r)['Running'])
        with self.assertRaises(QualificationError):fixture.SourceRuntimeTests().check(actual)
        cmd=shared.argv(fixture.PIN,fixture.REG,context=r)
        self.assertIn(r.NAME,cmd)
        self.assertIn('from '+r.ENTRY_MODULE+' import inside',cmd[-1])
        self.assertEqual((shared.RUN,shared.NAME,shared.MANIFEST,shared.PRIOR,shared.CPU_DEBIT),before)

    def test_new_settlement_carries_full_old_output_not_default_smaller_floor(self):
        actual=dict(State=dict(Running=False,ExitCode=0,OOMKilled=False),RestartCount=0)
        charges=shared.settle(dict(worker_deadline_epoch=r.DEADLINE),
            dict(cpu_seconds_charged=2000,read_bytes_charged=3*shared.GIB),
            dict(process_tree_cpu_seconds=1,process_io=dict(rchar=100)),
            dict(temp_bytes=0,output_bytes=r.MIB),actual,r.DEADLINE-1,context=r)
        self.assertEqual(charges['output_bytes'],37*r.MIB)

    def test_wrappers_pass_explicit_context_not_global_repin(self):
        for method,args in [('register',()),('run',('pin',)),('inside',('pin',))]:
            with patch.object(shared,method,return_value='generated') as call:
                self.assertEqual(getattr(r,method)(*args),'generated')
                call.assert_called_once_with(*args,context=r)

    def test_source_packet_refuses_missing_debit_or_extra_get_publication(self):
        value=dict(packet=r.PACKET,provider_gets=0,publication=False,old_costs_reset=False,
            prior_queue_source_zip_sha256=r.OLD_ZIP_PIN,prior_failure_journal_sha256=r.JOURNAL_PIN,
            cpu_debit=r.CPU_DEBIT,read_debit=r.READ_DEBIT,output_reserve=r.OUTPUT_RESERVE,
            okx_release_index_sha256=r.OKX_INDEX_PINS)
        r.validate_source_packet(value)
        for key,bad in [('cpu_debit',1080),('read_debit',shared.READ_DEBIT),('publication',True),
                        ('provider_gets',1),('prior_failure_journal_sha256','a'*64)]:
            with self.subTest(key=key),self.assertRaises(QualificationError):
                r.validate_source_packet(dict(value,**{key:bad}))
