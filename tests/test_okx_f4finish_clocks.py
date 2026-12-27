"""Separate worker and whole-transaction hard clocks; no operational grant."""
import unittest
from tools.okx_overnight import n2_services as n,f4_production18_protocol as p


class Clocks(unittest.TestCase):
    def test_worker_does_not_inherit_publisher_user_transaction_clock(self):
        for mode in ('eth-rest','venue'):
            self.assertEqual(n.worker_profile(mode)['wall_seconds'],3600)
            self.assertEqual(n.transaction_wall_seconds(mode),5400)
            self.assertEqual(n.worker_profile(mode)['cpu_count'],1)
            self.assertEqual(n.worker_profile(mode)['memory_bytes'],1024**3)
            self.assertEqual(n.worker_deadline(mode,started=1000,work_deadline=6400),4600)
            self.assertEqual(n.worker_deadline(mode,started=1000,work_deadline=1500),1500)
            self.assertIn('TimeoutStartSec=5460\n',n.service(mode))

    def test_archive_remains_same_and_unknown_or_invalid_clock_refused(self):
        self.assertEqual(n.worker_profile('eth-archive')['cpu_count'],2)
        self.assertEqual(n.worker_profile('eth-archive')['memory_bytes'],2*1024**3)
        self.assertEqual(n.transaction_wall_seconds('eth-archive'),3600)
        for mode,start,end in (('latest',1,2),('venue',0,2),('venue',2,1),('venue',True,2)):
            with self.subTest(mode=mode,start=start),self.assertRaises(ValueError):
                n.worker_deadline(mode,started=start,work_deadline=end)

    def test_protected_work_limits_use_transaction_not_worker_clock(self):
        # The exact shape is intentionally explicit; no native/runtime IO.
        cfg={k:'a'*64 for k in ('source_zip_sha256','accepted_control_sha256',
            'commissioning_certificate_sha256','activation_binding','scope_sha256',
            'growth_baseline_sha256','manifest_sha256')}
        limits=p.daily.costs(cpu_millis=100000,read_bytes=1024**3,output_bytes=4*p.MIB,wall_millis=5400000)
        cfg.update(schema=p.CONFIG_SCHEMA,work_limits={m:dict(limits,
            wall_millis=n.transaction_wall_seconds(m)*1000) for m in n.MODES})
        self.assertIs(p.checked_config(cfg),cfg)
        cfg['work_limits']['venue']['wall_millis']+=1
        with self.assertRaises(ValueError):p.checked_config(cfg)


if __name__=='__main__':unittest.main()
