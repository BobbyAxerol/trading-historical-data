"""Tiny stdlib fixtures for the separately approved HOST adapter only."""
import ast
import copy
from pathlib import Path
import tempfile
import unittest

from tools.okx_overnight import f4window_host_closeout as host


class HostCalendarTests(unittest.TestCase):
    def functions(self):
        root=Path(__file__).resolve().parents[1]
        def function(path):
            return next(n for n in ast.parse(path.read_bytes()).body
                        if isinstance(n,ast.FunctionDef) and n.name=='calendar')
        return (function(root/'tools/okx_overnight/f4window_control.py'),
                function(root/host.MODULE))

    def test_exact_ast_only_time_api_change(self):
        host.checked_ast(*self.functions())

    def test_unchanged_bad_api_rejected(self):
        old,_=self.functions()
        with self.assertRaises(host.f.Refused):host.checked_ast(old,old)

    def test_extra_statement_rejected(self):
        old,new=self.functions()
        new=copy.deepcopy(new);new.body.append(ast.Pass())
        with self.assertRaises(host.f.Refused):host.checked_ast(old,new)

    def test_no_time_api_call_rejected(self):
        old,new=self.functions()
        for node in ast.walk(old):
            if isinstance(node,ast.Attribute) and node.attr=='now':node.attr='now_ms'
        with self.assertRaises(host.f.Refused):host.checked_ast(old,new)

    def test_real_api_is_now_ms(self):
        from tools.okx_overnight import f4_production18_control as ctl
        self.assertTrue(callable(ctl.now_ms));self.assertFalse(hasattr(ctl,'now'))

    def test_original_stop_bytes_are_authenticated(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);(root/'STOP.json').write_bytes(b'original')
            pins={'STOP.json':host.sha(b'original')}
            host.check_pins(root,pins)
            (root/'STOP.json').write_bytes(b'relabelled')
            with self.assertRaises(host.f.Refused):host.check_pins(root,pins)

    def test_future_actions_in_exact_order(self):
        for number,name in enumerate(host.NEXT):
            done=list(host.NEXT[:number]);host.check_order(name,done,done)

    def test_failed_or_unresolved_intent_cannot_replay(self):
        with self.assertRaises(host.f.Refused):host.check_order('renewal',[],['renewal'])

    def test_skipping_config_cannot_start_get(self):
        with self.assertRaises(host.f.Refused):host.check_order('renewal',[],[])

    def test_replaying_completed_renewal_is_rejected(self):
        with self.assertRaises(host.f.Refused):host.check_order('renewal',list(host.NEXT[:2]),list(host.NEXT[:2]))

    def test_no_arbitrary_action(self):
        for action in ('calendar','native_a','finite','create','canary','install'):
            with self.assertRaises(host.f.Refused):host.check_order(action,[],[])

    def test_existing_unchanged_caps(self):
        row=host.a.plan()['actions']['closeout']
        self.assertEqual(row,dict(cpu_millis=300000,read_bytes=2*1024**3,
                                  output_bytes=64*1024**2,wall_seconds=900))
        self.assertEqual(host.a.PREP_END,1795518000)
        self.assertEqual(host.a.DEADLINE,1795579200)
        self.assertEqual(host.a.PREP['cpu_millis'],6000000)


if __name__=='__main__':unittest.main()
