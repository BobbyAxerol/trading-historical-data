import unittest
from tools.okx_overnight import n2_r1 as old, n2_r2 as r


class R2Tests(unittest.TestCase):
    def test_new_clock_and_path_never_renew_old_authority(self):
        self.assertEqual(r.DEADLINE-r.STARTED,2700)
        self.assertNotEqual(r.RUN,old.RUN)
        self.assertGreater(r.STARTED,old.DEADLINE)
        facts=dict(now=r.STARTED+1,cpu=120,reads=64*old.MIB,output=8*old.MIB,temporary=64*old.MIB)
        old.fence(**facts,context=r)
        with self.assertRaises(Exception):old.fence(**facts)
        with self.assertRaises(Exception):old.fence(**dict(facts,now=r.DEADLINE-60),context=r)

    def test_frozen_bootstrap_routes_to_named_r2_without_altering_r1(self):
        actual=old.bootstrap('a'*64,'fixture',context=r)[-1]
        self.assertIn('from tools.okx_overnight.n2_r2 import inside;',actual)
        self.assertIn('from tools.okx_overnight.n2_r1 import inside;',old.bootstrap('a'*64,'fixture')[-1])
        self.assertIn('tests.test_okx_n2_r2',r.TESTS)


if __name__=='__main__':unittest.main()
