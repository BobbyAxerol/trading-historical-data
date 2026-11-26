import math
import unittest
from tools import f4_slot_wait_20261126 as m

class FixedQueueClock(unittest.TestCase):
    def test_fixed_end_and_own3600(self):
        first=m.END-1800
        m.clock(first,m.END,first+1)
        for args in ((first,m.END, m.END),(first,m.END+1,first+1),
                (first,m.END,first-1),(first-3601,m.END,first),
                (first,m.END,float('nan')),(True,m.END,first)):
            with self.assertRaises(ValueError):m.clock(*args)
    def test_no_go_no_action(self):
        first=m.END-1800
        self.assertTrue(m.permitted(b'R',b'G',first+1,first,m.END))
        for ready,go in ((b'',b'G'),(b'R',b''),(b'R',b'X'),(b'X',b'G')):
            with self.assertRaises(ValueError):m.permitted(ready,go,first+1,first,m.END)
    def test_expiry_race_cannot_begin(self):
        with self.assertRaises(ValueError):m.permitted(b'R',b'G',m.END,m.END-1800,m.END)
    def test_adapter_excluded_from_frozen_native(self):
        from tools.okx_overnight import f4_production18_native as n
        self.assertNotIn(m.MODULE,n.SOURCE_ROOTS)
        self.assertNotIn(m.TEST,n.SOURCE_ROOTS)
        self.assertNotIn(m.TEST[:-3].replace('/','.'),n.NEW)
    def test_no_wait_reset(self):
        self.assertEqual(m.extra_remaining([1200,2399]),1)
        self.assertEqual(m.extra_remaining([3600]),0)
        for values in ([3601],[-1],[True],[1.0]):
            with self.assertRaises(ValueError):m.extra_remaining(values)

if __name__=='__main__':unittest.main()
