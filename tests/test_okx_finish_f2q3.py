"""New N3 context gates; no original market-data access."""
import hashlib
import inspect
import tempfile
from types import SimpleNamespace
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from tools.okx_overnight import f_finish_f2q3_context as c
from tools.okx_overnight import f_finish_f2q3_package as fixtures
from tools.okx_overnight import f_finish_f2q3_publish as publication
from tools.okx_overnight import f_finish_f2q3_probe as probe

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
        self.assertIn('f2q3-20261117',probe.NAME)
        self.assertEqual(publication.NAME,probe.NAME+'package')

    def test_production_helper_is_new_not_monkeypatch(self):
        self.assertIn('f_finish_owned_child_v2',Path(fixtures.__file__).read_text())
        self.assertIn('exact.reader_regression',Path(__file__).resolve().parents[1].joinpath(
            'tools/okx_overnight/f_finish_f2q3_control.py').read_text())

    def test_exact_wheel_program_no_skips(self):
        raw=fixtures.reader_program('/fixture/artifact.whl','/fixture/source')
        compile(raw,'<generated>','exec')
        self.assertIn('not r.skipped',raw)
        self.assertIn('r.testsRun>=42',raw)
        self.assertIn('m.__file__',raw)

class ProductionInterfaceTests(unittest.TestCase):
    def test_regression_has_explicit_bounded_reserve(self):
        params=inspect.signature(fixtures.reader_regression).parameters
        self.assertEqual(params['read_reserve'].default,4*1024**3)
        self.assertNotIn('read_reserve',inspect.signature(fixtures.reader_program).parameters)

    def test_production_call_forwards_smaller_preflight_reserve(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder).resolve();source=root/'source';work=root/'work'
            alias=source/'collectors/okx/liquidity_pilot';alias.mkdir(parents=True);work.mkdir()
            for name in fixtures.FIXTURES:(alias/name).write_text('# generated fixture\n')
            report=dict(status='F2Q3_EXACT_WHEEL_COMPLETE_FIXTURE_REGRESSION',
                codec_versions=fixtures.old.CODECS,tests=42,failures=0,errors=0,skipped=0)
            with patch.object(fixtures.metadata,'pinned'),patch.object(fixtures.metadata,'last_json',return_value=report),patch.object(fixtures.child,'child',return_value={}) as child:
                got=fixtures.reader_regression(root,source,work,
                    {'reader':{'reference':{'path':'reader.whl','sha256':'a'*64}}},
                    guard=lambda:None,charge=lambda kind,size:None,read_reserve=512*1024**2)
            self.assertEqual(got['fixtures'],report)
            self.assertEqual(child.call_args.kwargs['read_reserve'],512*1024**2)

if __name__=='__main__':unittest.main()
