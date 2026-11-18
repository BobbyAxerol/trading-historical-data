"""Tiny content/negative fixtures, never actual host commissioning evidence."""
from copy import deepcopy
from pathlib import Path
import unittest
from unittest.mock import patch

from tests.test_okx_finish_f4_consumer import parameters
from tools.okx_overnight import f_finish_f4_consumer as consumer
from tools.okx_overnight import f_finish_f4_ongoing_host as host
from tools.okx_overnight import f_finish_f4_publish as publish
from tools.okx_overnight import f_finish_f4_shadow as shadow


class OngoingHostTests(unittest.TestCase):
    def query(self):
        now = (consumer.FINISH//86400+10)*86400+3600
        p = parameters(); p.update(mode='post', deadline_epoch=now+3600)
        p['ongoing_work'] = dict(schema=consumer.ONGOING_QUERY,
            commissioning_certificate_sha256='1'*64, accepted_control_sha256='2'*64,
            daily_work_token='3'*64, source_zip_sha256='4'*64,
            work_started_ms=(now-60)*1000, work_deadline_ms=(now+3600)*1000,
            service_mode='eth-rest', cycle=p['cycle'])
        return p, now

    def test_ongoing_probe_uses_distinct_day_work_not_finite_f_clock(self):
        p, now = self.query()
        self.assertGreater(now, consumer.FINISH)
        root, _ = consumer.config(p, now=now)
        self.assertEqual(root, consumer.STORAGE)
        old = deepcopy(p); old.pop('ongoing_work')
        with self.assertRaisesRegex(ValueError, 'ORIGINAL_FINITE_CLOCK'):
            consumer.config(old, now=now)

    def test_ongoing_probe_rejects_archive_extra_scope_future_and_mutated_clock(self):
        p, now = self.query()
        changes = [('service_mode', 'eth-archive'), ('cycle', '9'*64),
            ('work_started_ms', (now+1)*1000), ('work_started_ms', True),
            ('work_deadline_ms', p['ongoing_work']['work_deadline_ms']+1),
            ('commissioning_certificate_sha256', 'not-a-pin')]
        for key, value in changes:
            bad = deepcopy(p); bad['ongoing_work'][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError): consumer.config(bad, now=now)
        bad = deepcopy(p); bad['ongoing_work']['finite_token'] = 'a'*64
        with self.assertRaises(ValueError): consumer.config(bad, now=now)
        p['mode'] = 'baseline'
        with self.assertRaises(ValueError): consumer.config(p, now=now)

    def test_cpu_upper_bound_respects_actual_two_cpu_archive_not_one_cpu_bound(self):
        self.assertEqual(host.cpu_upper_bound(None, started=100, now=110, cpus=1), 11)
        self.assertEqual(host.cpu_upper_bound(None, started=100, now=110, cpus=2), 21)
        sample = dict(cpu_seconds=5.1, observed_epoch=106)
        self.assertEqual(host.cpu_upper_bound(sample, started=100, now=110, cpus=2), 15)
        for cpus in (True, 0, 3):
            with self.assertRaises(ValueError): host.cpu_upper_bound(None, started=100, now=110, cpus=cpus)
        with self.assertRaises(ValueError):
            host.cpu_upper_bound(dict(cpu_seconds=0, observed_epoch=111), started=100, now=110, cpus=1)

    def test_independent_deadline_watchdog_is_same_day_work_not_finite_or_updater_timer(self):
        _, now = self.query()
        argv = host.watchdog_argv(cid='a'*64, source_pin='b'*64, name='primus-hmd-okx-f4-ongoing',
            command=['-I', '-B', '-c', 'pass'], deadline=now+3600, now=now)
        self.assertIn('--on-active=3540s', argv)
        self.assertIn('--property=RuntimeMaxSec=75', argv)
        self.assertNotIn('enable', argv); self.assertNotIn('OnCalendar', ' '.join(argv))
        for deadline in (now+30, (int(now)//86400+1)*86400+1):
            with self.assertRaises(ValueError):
                host.watchdog_argv(cid='a'*64, source_pin='b'*64, name='primus-hmd-okx-f4-ongoing',
                    command=['-c', 'pass'], deadline=deadline, now=now)

    def test_constructor_refuses_generic_green_context_before_any_files_or_commands(self):
        with patch.object(host, 'pinned') as read, patch.object(host.subprocess, 'run') as run:
            with self.assertRaises(ValueError):
                host.OngoingHost(admission=object(), work=object(), folder='/tmp/not-real',
                    source='/tmp/no', registration_pin='a'*64, command=['pass'],
                    guard=lambda:None, charge=lambda *args:None)
            read.assert_not_called(); run.assert_not_called()

    def test_finite_shadow_namespace_never_silently_accepts_ongoing_folder(self):
        folder = Path(host.profile.CONTROL)/'f4-ongoing'/('a'*64)
        with self.assertRaises(ValueError): shadow.reported_folder(folder)
        with self.assertRaises(ValueError): shadow.reported_folder(folder, ongoing_host=object())

    def test_publisher_rejects_untyped_ongoing_green_before_assembly_or_cas(self):
        with patch.object(publish, 'Assembly') as assembly, patch.object(publish, 'Placement') as place:
            with self.assertRaises(ValueError):
                publish.publish('/tmp/not-real', source='/tmp/no', command=['pass'],
                    registration_pin='a'*64, shared=object(), ongoing_host=object(),
                    guard=lambda:None, charge=lambda *args:None)
            assembly.assert_not_called(); place.assert_not_called()


if __name__ == '__main__': unittest.main()
