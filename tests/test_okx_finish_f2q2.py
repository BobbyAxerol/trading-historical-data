"""New N3 context gates; no original market-data access."""
import hashlib
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from tools.okx_overnight import f_finish_f2q2_context as c
from tools.okx_overnight import f_finish_f2q2_package as fixtures
from tools.okx_overnight import f_finish_f2q2_publish as publication
from tools.okx_overnight import f_finish_f2q2_probe as probe

class OvernightContextTests(unittest.TestCase):
    def authority(self,**changes):
        value=dict(first_prep_epoch=c.FIRST,deadline_epoch=c.DEADLINE,added_caps=c.CAPS,
            prep_caps=dict(cpu_seconds=2400,read_bytes=8*c.GIB,output_bytes=256*c.MIB),
            package_caps=c.PACKAGE,control_caps=c.CONTROL,
            old_settlements_immutable=True,max_data_worker_starts=0,provider_gets=0,raw_deleted=0,
            max_publication_starts=1,max_user_probe_starts=4)
        value.update(changes);return json.dumps(value,sort_keys=True).encode()

    def validate(self,raw,now=None):
        with patch.object(c,'AUTHORITY',hashlib.sha256(raw).hexdigest()):
            return c.authority(raw,now=c.FIRST+1 if now is None else now)

    def test_fixed_10_vietnam(self):
        self.assertEqual(c.DEADLINE,1794884400)
        self.validate(self.authority())
        with self.assertRaises(ValueError):self.validate(self.authority(),now=c.DEADLINE-120)

    def test_no_deadline_renewal(self):
        with self.assertRaises(ValueError):self.validate(self.authority(deadline_epoch=c.DEADLINE+1))

    def test_caps_fit_including_prep(self):
        for key in c.CAPS:
            self.assertLessEqual(sum(v[key] for v in (c.PREP,c.PACKAGE,c.CONTROL)),c.CAPS[key])

    def test_old_costs_remain(self):
        with self.assertRaises(ValueError):self.validate(self.authority(old_settlements_immutable=False))

    def test_no_data_fetch_or_worker(self):
        for key in ('max_data_worker_starts','provider_gets','raw_deleted'):
            with self.subTest(key=key),self.assertRaises(ValueError):
                self.validate(self.authority(**{key:1}))

    def test_separate_actual_unit(self):
        self.assertIn('f2q2-20261117',probe.NAME)
        self.assertEqual(publication.NAME,probe.NAME+'package')

    def test_production_helper_is_new_not_monkeypatch(self):
        self.assertIn('f_finish_owned_child_v2',Path(fixtures.__file__).read_text())
        self.assertIn('exact.reader_regression',Path(__file__).resolve().parents[1].joinpath(
            'tools/okx_overnight/f_finish_f2q2_control.py').read_text())

    def test_exact_wheel_program_no_skips(self):
        raw=fixtures.reader_program('/fixture/artifact.whl','/fixture/source')
        compile(raw,'<generated>','exec')
        self.assertIn('not r.skipped',raw)
        self.assertIn('r.testsRun>=42',raw)
        self.assertIn('m.__file__',raw)

if __name__=='__main__':unittest.main()
