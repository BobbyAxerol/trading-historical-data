"""Tiny additive-authority and exact fixture-closure tests; no runtime IO."""
import ast
import hashlib
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from tools.okx_overnight import f_finish_f2p_context as c
from tools.okx_overnight import f_finish_f2p_package as fixtures
from tools.okx_overnight import f_finish_f2p_publish as publication
from tools.okx_overnight import f_finish_f2p_probe as probe


class PublicationOnlyTests(unittest.TestCase):
    def authority(self,**changes):
        value=dict(first_prep_epoch=c.FIRST,deadline_epoch=c.DEADLINE,added_caps=c.CAPS,
            prep_caps=c.PREP,package_caps=c.PACKAGE,control_caps=c.CONTROL,
            old_settlements_immutable=True,max_data_worker_starts=0,provider_gets=0,raw_deleted=0,
            max_publication_starts=1,max_user_probe_starts=4)
        value.update(changes);return json.dumps(value,sort_keys=True).encode()

    def validate(self,raw,now=None):
        with patch.object(c,'AUTHORITY',hashlib.sha256(raw).hexdigest()):
            return c.authority(raw,now=c.FIRST+1 if now is None else now)

    def registration(self,**changes):
        value=dict(schema='HMD_F2P_PACKAGE_V1',authority_sha256=c.AUTHORITY,
            source_zip_sha256='a'*64,source_sha256={'fixture.py':'b'*64},
            worker_registration_sha256='c'*64,result_sha256=c.RESULT,
            actual_terminal_sha256='d'*64,manifest_sha256=c.MANIFEST,
            deadline_epoch=c.DEADLINE,phase_cpu_start_seconds=123,caps=c.PACKAGE)
        value.update(changes);return value

    def test_full_packet_no_refund_and_component_fit(self):
        self.validate(self.authority())
        for key in c.CAPS:self.assertLessEqual(sum(x[key] for x in (c.PREP,c.PACKAGE,c.CONTROL)),c.CAPS[key])

    def test_fixed_two_hour_clock(self):
        self.assertEqual(c.DEADLINE-c.FIRST,7200)
        with self.assertRaises(ValueError):self.validate(self.authority(),now=c.DEADLINE-120)

    def test_no_old_clock_reset(self):
        with self.assertRaises(ValueError):self.validate(self.authority(deadline_epoch=c.DEADLINE+1))

    def test_no_data_worker_authority(self):
        with self.assertRaises(ValueError):self.validate(self.authority(max_data_worker_starts=1))

    def test_no_fetch_authority(self):
        with self.assertRaises(ValueError):self.validate(self.authority(provider_gets=1))

    def test_no_raw_deletion(self):
        with self.assertRaises(ValueError):self.validate(self.authority(raw_deleted=1))

    def test_historical_settlements_mandatory(self):
        with self.assertRaises(ValueError):self.validate(self.authority(old_settlements_immutable=False))

    def test_one_package_not_retry(self):
        with self.assertRaises(ValueError):self.validate(self.authority(max_publication_starts=2))

    def test_four_actual_user_starts_only(self):
        with self.assertRaises(ValueError):self.validate(self.authority(max_user_probe_starts=5))

    def test_registration_has_separate_source_and_old_result(self):
        self.assertEqual(publication.registration(self.registration(),now=c.FIRST+1)['result_sha256'],c.RESULT)

    def test_registration_refuses_pin_drift(self):
        with self.assertRaises(ValueError):publication.registration(self.registration(manifest_sha256='e'*64),now=c.FIRST+1)

    def test_registration_no_extra_fields(self):
        with self.assertRaises(ValueError):publication.registration(self.registration(retry=True),now=c.FIRST+1)

    def test_registration_no_budget_increase(self):
        with self.assertRaises(ValueError):publication.registration(self.registration(caps=dict(c.PACKAGE,cpu_seconds=6001)),now=c.FIRST+1)

    def test_fixture_program_has_correct_dynamic_aliases(self):
        program=fixtures.reader_program(Path('/fixture/wheel.whl'),Path('/fixture/source'))
        self.assertIn('/fixture/source/collectors/okx/liquidity_pilot',program)
        self.assertIn('liquidity_parquet.py',program)
        self.assertIn('reader_candidate.py',program)
        self.assertIn('m.__file__',program)
        self.assertNotIn('skipTest',program)
        compile(program,'<fixture>','exec')

    def test_fixture_threshold_not_weakened(self):
        program=fixtures.reader_program('/fixture/wheel.whl','/fixture/source')
        self.assertIn('r.testsRun>=42',program)
        self.assertIn('not r.skipped',program)
        for module in fixtures.old.READER_TESTS:self.assertIn(module,program)

    def test_new_unit_names_old_private_denial_target(self):
        self.assertIn('f2p-20261116',probe.NAME)
        self.assertIn('20261116-F2-M-v1/worker-1/control/worker-registration.json',str(probe.PRIVATE))
        self.assertNotEqual(publication.NAME,publication.predecessor.NAME)

    def test_native_security_is_actual_not_projected(self):
        raw=Path(publication.__file__).read_text()
        self.assertIn('relative==UNIT',raw)
        self.assertNotIn('predecessor.security(',raw)

    def test_controller_has_no_worker_factory(self):
        path=Path(__file__).resolve().parents[1]/'tools/okx_overnight/f_finish_f2p_control.py'
        raw=path.read_text();ast.parse(raw)
        self.assertNotIn("'docker','run'",raw)
        self.assertNotIn('runtime.argv(',raw)
        self.assertIn('package.witnesses_unchanged',raw)
        self.assertIn("for mode in ('shadow','post')",raw)
        self.assertIn('F2P_EXACT_ONE_DATASET_CAS',raw)


if __name__=='__main__':unittest.main()
