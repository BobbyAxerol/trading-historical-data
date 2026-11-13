"""Tiny pure admission qualification; no runtime launch."""
import unittest
from tools.okx_overnight import night_n2 as n
from tools.okx_overnight.night_n2_v04_control import qualify


class Qualification(unittest.TestCase):
    def inputs(self):
        return (dict(stage='FIT_GATE', reason='A1_PILOT_ESTIMATE_DOES_NOT_FIT_STOP',
                    status='STOPPED_RETAINED_NO_IMPLICIT_RETRY'),
                dict(State=dict(Status='exited', Running=False, ExitCode=1, OOMKilled=False), RestartCount=0),
                dict(passed=True, tests_run=769, errors=0, failures=0, skipped=0))

    def test_resource_refusal_never_turns_nonbook_into_pass(self):
        result = qualify(*self.inputs())
        self.assertFalse(result['nonbook_acceptance_pass'])
        self.assertFalse(result['a1_retry'])
        self.assertTrue(result['core5_independent_first_worker'])

    def test_any_unclean_terminal_or_different_reason_is_not_qualifying(self):
        for field, value in [('OOMKilled', True), ('ExitCode', 137), ('Running', True)]:
            values = self.inputs(); values[1]['State'][field] = value
            with self.assertRaises(n.N2Error): qualify(*values)
        values = self.inputs(); values[0]['reason'] = 'SCHEMA_ERROR'
        with self.assertRaises(n.N2Error): qualify(*values)
        values = self.inputs(); values[2]['skipped'] = 1
        with self.assertRaises(n.N2Error): qualify(*values)


if __name__ == '__main__': unittest.main()
