"""Tiny owned-generation/terminal-race tests; no market data or network."""
import json
import os
import select
import subprocess
from pathlib import Path
from types import SimpleNamespace
import sys
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f_finish_owned_child_v2 as owned

def stat(pid=123,start='99',group=None):
    fields=['S','1',str(group or pid),str(group or pid)]+['0']*15+[start]
    return str(pid)+' (fixture) '+' '.join(fields)

class OwnedChildTests(unittest.TestCase):
    def test_terminal_proof_direct_child_only(self):
        self.assertTrue(owned.terminal_owned(SimpleNamespace(pid=123,poll=lambda:0),123))
        self.assertFalse(owned.terminal_owned(SimpleNamespace(pid=123,poll=lambda:0),124))
        self.assertFalse(owned.terminal_owned(SimpleNamespace(pid=123,poll=lambda:None),123))

    def proc(self,live):
        process=SimpleNamespace(pid=123,poll=lambda:None if live else 0)
        def read(path,*args,**kwargs):
            if path.name=='stat':return stat()
            if path.name=='io':raise PermissionError('fixture inaccessible')
            return ''
        return process,read

    def test_terminal_permission_race_keeps_full_unknown(self):
        process,read=self.proc(False);seen={(123,'99'):42}
        with patch.object(Path,'read_text',read):
            self.assertEqual(owned.sample(process,seen,{}),42)
        self.assertEqual(seen,{(123,'99'):42})

    def test_live_permission_error_fails_closed(self):
        process,read=self.proc(True)
        with patch.object(Path,'read_text',read),self.assertRaises(PermissionError):
            owned.sample(process,{},{})

    def test_unrelated_group_refused_before_io(self):
        with patch.object(Path,'read_text',lambda path:stat(group=456)):
            with self.assertRaisesRegex(ValueError,'PROCESS_GROUP_SESSION'):
                owned.sample(SimpleNamespace(pid=123),{},{})

    def test_pid_reuse_refused(self):
        with patch.object(Path,'read_text',lambda path:stat(start='100')):
            with self.assertRaisesRegex(ValueError,'PID_GENERATION_CHANGED'):
                owned.sample(SimpleNamespace(pid=123),{}, {123:(123,'99')})

    def test_live_io_count_is_monotone(self):
        process=SimpleNamespace(pid=123,poll=lambda:None)
        def read(path):
            if path.name=='stat':return stat()
            if path.name=='io':return 'rchar: 77\n'
            return ''
        values={(123,'99'):123}
        with patch.object(Path,'read_text',read):
            self.assertEqual(owned.sample(process,values,{}),123)

    def test_actual_descendant_with_independent_session(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve();costs=[]
            code="import subprocess,sys,time;p=subprocess.Popen([sys.executable,'-c','import time;time.sleep(.3)'],start_new_session=True);p.wait();print('nested-ok')"
            report=owned.child([sys.executable,'-I','-B','-c',code],root/'nested.log',
                cwd=root,tmp=root,guard=lambda:None,charge=costs.append,
                timeout=5,read_reserve=32*1024**2)
            self.assertEqual(report['terminal_exit_code'],0)
            self.assertEqual(costs,[32*1024**2])

    def test_actual_pidfd_binds_terminal_descendant_generation(self):
        process=subprocess.Popen([sys.executable,'-I','-B','-c','pass'],start_new_session=True)
        descriptor=os.pidfd_open(process.pid,0)
        try:
            fields=Path('/proc',str(process.pid),'stat').read_text().rsplit(')',1)[1].split()
            identity=(process.pid,fields[19]);poller=select.poll()
            poller.register(descriptor,select.POLLIN)
            self.assertTrue(poller.poll(2000))
            self.assertTrue(owned.terminal_owned(SimpleNamespace(pid=os.getpid()),process.pid,identity))
            with self.assertRaisesRegex(ValueError,'TERMINAL_GENERATION'):
                owned.terminal_owned(SimpleNamespace(pid=os.getpid()),process.pid,(process.pid,'wrong'))
        finally:
            os.close(descriptor);process.wait(timeout=2)

    def test_actual_production_child_and_reservation(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve();costs=[]
            report=owned.child([sys.executable,'-I','-B','-c','print("owned-child-ok")'],
                root/'child.log',cwd=root,tmp=root,guard=lambda:None,charge=costs.append,
                timeout=5,read_reserve=32*1024**2)
            self.assertEqual(costs,[32*1024**2])
            self.assertEqual(report['terminal_exit_code'],0)
            self.assertFalse(report['terminal_rchar_complete'])
            self.assertEqual((root/'child.log').read_text().strip(),'owned-child-ok')

    def test_actual_nonzero_child_not_accepted(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve();costs=[]
            with self.assertRaisesRegex(ValueError,'NONZERO'):
                owned.child([sys.executable,'-I','-B','-c','raise SystemExit(7)'],
                    root/'child.log',cwd=root,tmp=root,guard=lambda:None,charge=costs.append,
                    timeout=5,read_reserve=32*1024**2)
            self.assertEqual(costs,[32*1024**2])

if __name__=='__main__':unittest.main()
