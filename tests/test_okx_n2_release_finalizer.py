"""Tiny metadata-only no-reset handoff fixtures; never starts a worker."""
import unittest

from tools.okx_overnight.night_n2 import N2Error
from tools.okx_overnight.night_n2_release_control import settled_debit


class FinalizerDebitTests(unittest.TestCase):
    def debit(self, value=647.431062, ordinal=2, status='N203_PRIVATE_PREPARATION_PASS_NOT_PUBLICATION'):
        return settled_debit(dict(worker_start_ordinal=ordinal,cpu_debit=500),
            dict(status=status,resources=dict(cpu_seconds_charged=value)))

    def test_rounds_up_preserves_history_and_reserves_finalizer_prep(self):
        self.assertEqual(self.debit(),698)

    def test_never_resets_or_accepts_nonfinite_cost(self):
        for value in (499, float('nan'), float('inf'), -1):
            with self.assertRaises(N2Error):self.debit(value)

    def test_no_remaining_finalization_budget_means_stop(self):
        with self.assertRaises(N2Error):self.debit(3490)

    def test_missing_actual_preparation_or_wrong_worker_ordinal_refused(self):
        with self.assertRaises(N2Error):self.debit(ordinal=3)
        with self.assertRaises(N2Error):self.debit(status='STARTED')
