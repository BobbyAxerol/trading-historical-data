"""Generated publication-only authority/cost/profile contracts; no activation."""
import inspect
import sqlite3
import unittest
from tools.okx_overnight import f_finish_f3x_budget as b,f_finish_budget as f
from tools.okx_overnight import f_finish_f3x_control as c,f_finish_f3x_runtime as r
from tools.okx_overnight import f3x_env_host as e

class CloseoutTests(unittest.TestCase):
    def test_full_packet_fits_without_refund_or_native_restart(self):
        total={k:b.PREP[k]+b.RESERVATION[k] for k in b.PREP}
        self.assertTrue(b.fits(total));self.assertEqual(total['cpu_millis'],9750000)
        self.assertEqual(total['read_bytes'],129*b.GIB)
        self.assertEqual(b.WHOLE_CAPS['cpu_millis'],316000000)
        self.assertEqual(b.HISTORICAL['cpu_millis'],18199234)
        self.assertEqual(b.WHOLE_HISTORICAL['cpu_millis'],227512809)

    def test_only_approved_read_output_amendments_and_fixed_four_hours(self):
        self.assertEqual(b.DEADLINE-b.APPROVAL,4*3600)
        self.assertLess(b.DEADLINE,b.prior.DEADLINE)
        self.assertEqual(b.CAPS['read_bytes'],2417*b.GIB)
        self.assertEqual(b.CAPS['output_bytes'],23*b.GIB)
        self.assertFalse(b.fits(f.costs(read_bytes=131*b.GIB)))

    def test_no_native_start_or_build_in_actual_closeout_entry(self):
        text=inspect.getsource(c.run)
        for forbidden in ('docker.create','create_argv(','docker.start','artifact.build(','worker.native('):
            self.assertNotIn(forbidden,text)
        self.assertFalse(hasattr(r,'create_argv'))
        self.assertLess(text.index('compare_shadows(receipts)'),text.index('write_release_manifest('))
        self.assertIn('reg=native_reg',text)

    def test_exact_three_environments_and_new_context(self):
        self.assertEqual(e.ENVS,(('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv')))
        self.assertIn('20261117-F3X-v1',str(e.FOLDER))
        self.assertIn('budget.NATIVE',inspect.getsource(e.Session.__init__))
        self.assertIn('installed=True,venv=venv',inspect.getsource(e.finish))

    def test_settled_failure_cannot_be_reopened(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db:
            db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,authority TEXT,last_ms INTEGER,stop_reason TEXT,temp_peak INTEGER)')
            db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,stage TEXT,kind TEXT,source_sha TEXT,reserved TEXT,actual TEXT,state TEXT,fault TEXT,started_ms INTEGER,ended_ms INTEGER,gets INTEGER,response INTEGER)')
            now=int(b.APPROVAL*1000)
            db.execute('INSERT INTO meta VALUES(1,?,?,NULL,0)',(b.AUTHORITY,now))
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                (b.TOKEN,'F3','CLOSEOUT','a'*64,f.encoded(b.RESERVATION).decode(),'PENDING',now))
            b.settle(db,binding='b'*64,token=b.TOKEN,actual=b.RESERVATION,outcome='FAILED',fault='STOP',now_ms=now+1)
            self.assertEqual(db.execute('SELECT state FROM reservations').fetchone()[0],'FAILED')
            with self.assertRaises(f.Refused):b.settle(db,binding='b'*64,token=b.TOKEN,
                actual=b.RESERVATION,outcome='PASS',fault=None,now_ms=now+2)

if __name__=='__main__':unittest.main()
