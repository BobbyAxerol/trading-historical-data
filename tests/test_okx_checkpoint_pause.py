"""Real child SIGINT, frozen worker and exact bootstrap-finally semantics.

Synthetic fixtures only. No production mounts, requests or live process IDs.
"""
import ast
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest


def fixture_child(root, mode):
    from unittest.mock import patch
    from collectors.okx import derivative_batch as batch
    from collectors.okx import numeric_archive as numeric
    from collectors.okx.derivative_batch import AttemptLedger
    from tests.test_okx_derivative_batch import NativeBatchTests
    root = Path(root)
    packet = json.loads((root/'packet.json').read_text())
    raw, item = NativeBatchTests().source(root, day='2026-10-05')
    key = item['product']+'-'+item['day']
    packet.update(inputs=[item], adoptions={key: {}}, inventory_relative='fixture-inventory',
                  inventory_sha256='fixture', manifest_sha256='fixture')
    if mode in ('lease','cooperative'):
        packet.update(checkpoint_lease=dict(max_new_files=1,soft_wall_seconds=1800),
                      checkpoint_orchestration_sha256='fixture-grant')
    # Parent and child bind the same synthetic packet; production format is
    # tested by the existing matching-source suite, not relaxed in runtime.
    (root/'packet.json').write_text(json.dumps(packet))
    ledger_path = root/'ledger.json'
    ledger_doc = json.loads(ledger_path.read_text())
    ledger_doc['packet_sha256'] = batch.digest_json(packet)
    ledger_path.write_text(json.dumps(ledger_doc))
    original_read = Path.read_text
    original_sha = batch.sha
    original_accept = batch.MemberAudit.accept
    original_digest = numeric.table_digest
    original_commit = AttemptLedger.commit
    count = 0

    def ready():
        (root/'ready.json').write_text(json.dumps(dict(pid=os.getpid(), mode=mode)))
        while True:
            time.sleep(0.05)

    def accept(self, rows, group):
        original_accept(self, rows, group)
        if mode == 'normalization':
            ready()
        if mode == 'cooperative':
            (root/'checkpoint-pause.request.json').write_text(json.dumps(
                dict(reason='OWNER_REQUESTED',grant_sha256='fixture-grant')))

    def digest(table):
        nonlocal count
        count += 1
        result = original_digest(table)
        if mode == 'readback' and count == 2:
            ready()
        return result

    def commit(self, name, directory):
        if mode == 'before_commit':
            ready()
        original_commit(self, name, directory)
        if mode == 'after_commit':
            ready()

    def adopt(directory, selected, spec, input_root):
        if mode == 'missing_receipt':
            os._exit(23)
        import inspect
        frame = inspect.currentframe().f_back
        budget = frame.f_locals['budget']
        return batch.normalize_day(raw, selected, directory,
                                   budget, frame.f_locals['guard'])
    def read_text(path, *args, **kwargs):
        if str(path) == '/input/fixture-inventory':
            return '{}'
        return original_read(path, *args, **kwargs)

    def ledger(output, active_attempt=None):
        return AttemptLedger(Path(output)/'ledger.json', packet,
                             active_attempt=active_attempt)

    class Monitor:
        def __init__(self, *args):
            pass
        def wait(self, guard):
            guard()

    with patch.object(batch, 'output_ledger', ledger), \
         patch.object(batch, 'sha', lambda p: 'fixture' if str(p) in
             ('/input/fixture-inventory', '/storage/_primus_metadata/release_manifest.json')
             else original_sha(p)), \
         patch.object(batch, 'select_inputs', return_value=[item]), \
         patch.object(Path, 'read_text', read_text), \
         patch('collectors.okx.core30.MonitorGate', Monitor), \
         patch.object(batch, 'adopt_pilot', adopt), \
         patch.object(batch.MemberAudit, 'accept', accept), \
         patch.object(numeric, 'table_digest', digest), \
         patch.object(AttemptLedger, 'commit', commit):
        batch.run_batch(root, attempt=1)


def fixture_parent(root, mode):
    import resource
    from collectors.okx.derivative_batch import AttemptLedger
    from tools.resume_okx_derivatives30_20261110 import BOOTSTRAP
    root = Path(root)
    packet = dict(deadline_epoch=time.time()+300,
        limits=dict(cpu_seconds=300, wall_seconds=600, expanded_bytes=1024**2,
                    output_bytes=128*1024**2, free_floor_bytes=0))
    (root/'packet.json').write_text(json.dumps(packet))
    ledger = AttemptLedger(root/'ledger.json', packet)
    ledger.begin()
    started = time.monotonic()
    tree = ast.parse(BOOTSTRAP)
    final = next(node.finalbody for node in reversed(tree.body)
                 if isinstance(node, ast.Try) and node.finalbody)
    final_code = compile(ast.Module(body=final, type_ignores=[]),
                         'EXACT_FROZEN_BOOTSTRAP_FINALLY', 'exec')
    with (root/'child.log').open('w') as log:
        child = subprocess.Popen([sys.executable, '-I', '-B', '-c',
            "import sys;sys.path.insert(0,"+repr(str(Path(__file__).resolve().parents[1]))+
            ");from tests.test_okx_checkpoint_pause import fixture_child;fixture_child("+
            repr(str(root))+','+repr(mode)+')'], stdout=log, stderr=log)
        try:
            child.wait(timeout=20)
        finally:
            if child.poll() is None:
                child.kill()  # Only this isolated synthetic child, never live.
                child.wait()
            def output_ledger(output, active_attempt=None):
                return AttemptLedger(Path(output)/'ledger.json',
                    json.loads((Path(output)/'packet.json').read_text()),
                    active_attempt=active_attempt)
            def cpu():
                return time.process_time()+resource.getrusage(resource.RUSAGE_CHILDREN).ru_utime
            scope = dict(test=False, ledger=ledger, output=root, attempt=1,
                child_started=True, started=started, output_ledger=output_ledger,
                cgroup_cpu_seconds=cpu, json=json, time=time)
            exec(final_code, scope)


class CheckpointPauseTests(unittest.TestCase):
    def attempt(self, mode):
        from collectors.okx.derivative_batch import AttemptLedger
        from collectors.okx.numeric_archive import ArchiveError
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            program = ("import sys;sys.path.insert(0,"+repr(str(Path(__file__).resolve().parents[1]))+
                ");from tests.test_okx_checkpoint_pause import fixture_parent;fixture_parent("+
                repr(tmp)+','+repr(mode)+')')
            with (root/'parent.log').open('w') as log:
                parent = subprocess.Popen([sys.executable, '-I', '-B', '-c', program],
                                          stdout=log, stderr=log)
                try:
                    until = time.monotonic()+12
                    while (not (root/'ready.json').exists() and parent.poll() is None
                           and time.monotonic() < until):
                        time.sleep(0.025)
                    if mode not in ('missing_receipt','lease','cooperative'):
                        self.assertTrue((root/'ready.json').exists(),
                            (root/'parent.log').read_text()+
                            ((root/'child.log').read_text() if (root/'child.log').exists() else ''))
                        pid = json.loads((root/'ready.json').read_text())['pid']
                        self.assertNotEqual(pid, parent.pid)
                        os.kill(pid, signal.SIGINT)
                    parent.wait(timeout=25)
                finally:
                    if parent.poll() is None:
                        parent.kill(); parent.wait()
            self.assertEqual(parent.returncode, 0, (root/'parent.log').read_text())
            state = json.loads((root/'ledger.json').read_text())
            packet = json.loads((root/'packet.json').read_text())
            if mode == 'missing_receipt':
                self.assertEqual(state['status'], 'RUNNING')
                self.assertIn('UNCLEAN_WORKER_STOP', (root/'parent.log').read_text())
                with self.assertRaises(ArchiveError):
                    AttemptLedger(root/'ledger.json', packet)
                return
            receipt = json.loads((root/'attempt-result.json').read_text())
            self.assertEqual(state['status'], 'STOPPED')
            self.assertFalse(receipt['success'])
            self.assertEqual(receipt['attempt'], 1)
            expected_error={'lease':'CheckpointLeaseYield','cooperative':'CheckpointPause'}.get(mode,'KeyboardInterrupt')
            self.assertIn(expected_error, receipt['error'])
            self.assertGreater(state['cpu_seconds'], 0)
            self.assertGreater(state['wall_seconds'], 0)
            self.assertEqual(state['expanded_bytes'], receipt['expanded_bytes'])
            self.assertGreater(state['expanded_bytes'], 0)
            committed = mode in ('after_commit','lease')
            self.assertEqual(len(state['completed']), int(committed))
            key = 'ETH-USD-optionchain-2026-10-05'
            directory = root/'days'/key
            self.assertTrue((root/'raw.tar.gz').exists())
            parts = list(directory.glob('*.parquet'))
            self.assertEqual(len(parts), 1)
            pq.ParquetFile(parts[0]).close()  # finally closed writer/footer.
            if committed:
                from collectors.okx.derivative_batch import verified_day
                prior = state['completed'][key]
                verified_day(directory, packet['inputs'][0],
                             prior['receipt_sha256'], prior['qualification_sha256'])
            resumed = AttemptLedger(root/'ledger.json', packet)
            remaining = resumed.begin()
            self.assertLess(remaining['cpu_seconds'], packet['limits']['cpu_seconds'])
            self.assertEqual(resumed.state['completed'], state['completed'])
            self.assertEqual(resumed.state['attempts'], 2)
            if committed:
                with self.assertRaises(ArchiveError):
                    resumed.commit(key, directory)

    def test_interrupt_normalization_closes_writer(self): self.attempt('normalization')
    def test_interrupt_readback_preserves_uncommitted_part(self): self.attempt('readback')
    def test_interrupt_before_commit_keeps_day_uncommitted(self): self.attempt('before_commit')
    def test_interrupt_after_commit_reuses_exact_checkpoint(self): self.attempt('after_commit')
    def test_unclean_child_cannot_manufacture_settled_receipt(self): self.attempt('missing_receipt')
    def test_scheduled_lease_settles_only_after_qualified_commit(self): self.attempt('lease')
    def test_cooperative_request_settles_without_external_signal(self): self.attempt('cooperative')


if __name__ == '__main__':
    unittest.main()
