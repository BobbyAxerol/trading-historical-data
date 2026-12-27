"""Host-only command/bootstrap fixtures; no services or containers started."""
import ast
import unittest
from unittest.mock import patch
from tools import f4_host_schedule_20261125 as s


class HostSchedule(unittest.TestCase):
    def test_only_known_exact_action_and_digest(self):
        for action in s.ACTIONS:
            ast.parse(s.bootstrap('a'*64,action))
        for pin,action in [('x'*64,'wait'),('a'*63,'wait'),('a'*64,'anything'),
                           ('a'*64,"wait';__import__('os')")]:
            with self.subTest(pin=pin,action=action),self.assertRaises(RuntimeError):s.bootstrap(pin,action)

    def test_same_installed_current_interpreter_and_isolated_pinned_source(self):
        command=s.exact_host_command('a'*64,'commission')
        self.assertEqual(command[:4],[s.PYTHON,'-I','-B','-c'])
        self.assertIn("hashlib.sha256(b).hexdigest()=='"+'a'*64+"'",command[-1])
        self.assertIn('F4_UTC_CACHE_PREFREEZE_20261125',command[-1])
        self.assertNotIn('/usr/bin/python3',command)
        self.assertNotIn('native',command[-1])

    def test_worker_members_are_not_host_edits(self):
        self.assertEqual(len(set(s.HOST_FILES)),4)
        self.assertTrue(all(name.startswith('tools/') and '/okx_overnight/' not in name
                            for name in s.HOST_FILES))

    def test_only_existing_host_followup_statements(self):
        self.assertEqual(set(s.STATEMENTS.values()),{'queue','heartbeat','alert','complete','install','finish'})
        self.assertFalse(any('canary' in value or 'fetch' in value for value in s.STATEMENTS))

    def test_no_kill_retry_or_build_bypass_in_owned_waiter(self):
        import inspect
        source=inspect.getsource(s.wait_for_slot_and_canary)
        self.assertIn("'/usr/local/bin/primus-build'",source)
        self.assertIn('process.returncode!=75',source)
        self.assertIn('start+1800',source)
        self.assertNotIn('.terminate(',source)
        self.assertNotIn('.kill(',source)
        self.assertNotIn('shell=True',source)

    def test_dispatch_has_current_process_preflight_before_commission_import(self):
        import inspect
        source=inspect.getsource(s.dispatch)
        self.assertLess(source.index('check_runtime();'),source.index('from tools.f4_host_successor_20261125 import commission'))


if __name__=='__main__':unittest.main()
