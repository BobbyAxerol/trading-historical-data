"""Generated F3 registration and cost arithmetic, no actual native admission."""
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f3_protocol as p


def registration():
    start=p.ACTIVATED+100
    value=dict(schema=p.SCHEMA,caps=dict(p.CAPS),phase_started_epoch=start,
        worker_deadline_epoch=start+p.CAPS['worker_wall_seconds'],
        deadline_epoch=start+p.CAPS['whole_wall_seconds'],f_deadline_epoch=p.DEADLINE,
        artifact_version='0.1.0rc13',boot_id='a'*8+'-'+'b'*4+'-'+'c'*4+'-'+'d'*4+'-'+'e'*12,
        storage_identity=[2048,1234],host_namespaces=dict(net='net:[1]',pid='pid:[2]',ipc='ipc:[3]'),
        tests=list(p.TESTS),expected_tests=p.EXPECTED_TESTS,
        reader_sha256={'data_loader.py':'a'*64,'storage_manifest.py':'b'*64},
        source_sha256={'data_loader.py':'a'*64,'storage_manifest.py':'b'*64})
    for key in ('activation_sha256','finite_token','source_zip_sha256','reader_input_zip_sha256',
            'reader_build_zip_sha256','manifest_sha256','predecessor_receipt_sha256','identity_sha256','policy_sha256'):value[key]='c'*64
    return value


class ProtocolTests(unittest.TestCase):
    def test_exact_frozen_registration_retains_separate_finalization_reserve(self):
        value=registration();self.assertIs(p.registration(value,now=p.ACTIVATED+101),value)
        self.assertLess(p.CAPS['worker_cpu_seconds']+p.CAPS['finalization_cpu_seconds']+
            p.CAPS['controller_cpu_seconds']+2500,30000)
        self.assertLess(p.CAPS['worker_read_bytes']+p.CAPS['finalization_read_bytes']+p.GIB,384*p.GIB)

    def test_unexpected_scope_caps_or_fixture_waiver_refuse(self):
        for change in (dict(unapproved=True),dict(caps=dict(p.CAPS,worker_cpu_seconds=99999)),
                dict(expected_tests=0),dict(tests=[]),dict(artifact_version='latest')):
            value=registration();value.update(change)
            with self.subTest(change=change),self.assertRaises(QualificationError):p.registration(value,now=p.ACTIVATED+101)

    def test_old_or_extended_worker_and_finalization_clock_refuse(self):
        for field,value in (('worker_deadline_epoch',p.DEADLINE),('deadline_epoch',p.DEADLINE+1),
                ('phase_started_epoch',float('nan')),('f_deadline_epoch',p.DEADLINE+1)):
            item=registration();item[field]=value
            with self.subTest(field=field),self.assertRaises(QualificationError):p.registration(item,now=p.ACTIVATED+101)
        with self.assertRaises(QualificationError):p.registration(registration(),now=p.DEADLINE)

    def test_missing_changed_reader_or_escaping_source_is_not_qualified(self):
        for key,name,value in (('source_sha256','data_loader.py','0'*64),
                ('source_sha256','../secret.py','0'*64),('source_sha256','tools//bad.py','0'*64),
                ('reader_sha256','collectors/private.py','0'*64)):
            item=registration();item[key][name]=value
            with self.subTest(key=key,name=name),self.assertRaises(QualificationError):p.registration(item,now=p.ACTIVATED+101)

    def test_synthetic_identity_or_host_namespace_is_required_not_assumed(self):
        for change in (dict(storage_identity=[2048,True]),dict(boot_id=''),dict(host_namespaces={})):
            item=registration();item.update(change)
            with self.subTest(change=change),self.assertRaises(QualificationError):p.registration(item,now=p.ACTIVATED+101)

    def fit(self,**change):
        args=dict(charged_cpu_seconds=60,charged_read_bytes=p.DECODE_RESERVE+p.BUILD_READ_RESERVE,
            policy_cpu_seconds=1,first_day_members=797,payload_cpu_seconds=2,
            first_day_payload_bytes=256*p.MIB,two_day_payload_bytes=512*p.MIB);args.update(change)
        return p.remaining_fit(**args)

    def test_full_policy_population_original_file_hashes_and_pilot_are_not_refunded(self):
        value=self.fit();self.assertEqual(value['policy_scale'],330)
        self.assertEqual(value['replay_complete_original_file_passes'],24)
        self.assertEqual(value['uncertainty_factor'],2)
        self.assertGreater(value['worker_total_read_estimate'],80*p.GIB)
        self.assertEqual(value['finalization_cpu_reserve'],9000);self.assertFalse(value['consumer_released'])

    def test_unfitted_cpu_or_original_bytes_refuses_not_silent_reduction(self):
        for change in (dict(policy_cpu_seconds=100),dict(two_day_payload_bytes=16*p.GIB),
                dict(first_day_members=1,policy_cpu_seconds=2)):
            with self.subTest(change=change),self.assertRaisesRegex(QualificationError,'DOES_NOT_FIT'):self.fit(**change)

    def test_unknown_float_zero_or_omitted_costs_cannot_admit_bulk(self):
        for change in (dict(policy_cpu_seconds=0),dict(payload_cpu_seconds=float('nan')),
                dict(charged_read_bytes=0),dict(first_day_payload_bytes=1.0),
                dict(two_day_payload_bytes=True),dict(first_day_members=True),
                dict(two_day_payload_bytes=10**400)):
            with self.subTest(change=change),self.assertRaises(QualificationError):self.fit(**change)


if __name__=='__main__':unittest.main()
