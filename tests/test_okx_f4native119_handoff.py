"""Tiny stdlib fixtures; no live/runtime access and no native1473 qualification claim."""
import tempfile
from pathlib import Path
import unittest
from tools.okx_overnight import f4native119_handoff as h


class ExternalHandoffTests(unittest.TestCase):
    def test_clock_fixed(self):
        h.clock(h.FIRST)
        h.clock(h.WAIT_END-1)
        for now in (h.FIRST-1, h.WAIT_END, h.WAIT_END+900):
            with self.assertRaises(ValueError):
                h.clock(now)

    def test_source_prep_not_rolling(self):
        h.clock(h.SOURCE_END-1, preparing=True)
        with self.assertRaises(ValueError):
            h.clock(h.SOURCE_END, preparing=True)

    def test_full_remaining_fits_at_wait_end(self):
        self.assertLess(h.WAIT_END+h.REMAINING, h.PREP_END)
        self.assertEqual(h.PREP_END-h.FIRST, 8840)

    def test_inclusive_full_debit(self):
        self.assertEqual(h.prices(), (5995, 78601256960, 2260729856))

    def test_memory_real_intervals_and_freshness(self):
        samples = [dict(epoch=t, bytes=8*h.GIB) for t in (100, 115, 130)]
        self.assertTrue(h.memory_valid(samples, 190))
        for now in (129, 191):
            self.assertFalse(h.memory_valid(samples, now))
        self.assertFalse(h.memory_valid(samples[:2], 130))
        samples[1]['epoch'] = 114
        self.assertFalse(h.memory_valid(samples, 130))

    def test_memory_floor(self):
        samples = [dict(epoch=t, bytes=8*h.GIB) for t in (100, 115, 130)]
        samples[0]['bytes'] -= 1
        self.assertFalse(h.memory_valid(samples, 130))

    def test_terminal_never_relabels_failure(self):
        state = dict(Status='exited', Pid=0, ExitCode=0, OOMKilled=False)
        self.assertTrue(h.terminal(dict(State=state, RestartCount=0)))
        for field, value in [('Status', 'running'), ('Pid', 1), ('ExitCode', 1), ('OOMKilled', True)]:
            self.assertFalse(h.terminal(dict(State=dict(state, **{field:value}), RestartCount=0)))
        self.assertFalse(h.terminal(dict(State=state, RestartCount=1)))

    def test_append_only_and_symlink_refusal(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'receipt.json'
            h.exclusive(path, dict(old_costs_reset=False))
            self.assertFalse(h.doc(path)['old_costs_reset'])
            with self.assertRaises(FileExistsError):
                h.exclusive(path, {})
            link = Path(folder)/'link'
            link.symlink_to(path)
            with self.assertRaises(ValueError):
                h.read(link)


if __name__ == '__main__':
    unittest.main()
