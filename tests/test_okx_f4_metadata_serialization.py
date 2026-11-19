"""Generated original JSON boundary fixtures, never host acceptance or IO."""
from copy import deepcopy
from decimal import Decimal
import json
import unittest

from collectors.okx.catalog import strict_json
from collectors.okx.venue_journal import encoded
from tools.okx_overnight.f4_metadata_number import native_number
from tools.okx_overnight import f_finish_f4_host_cycle as cycle
from tools.okx_overnight import f_finish_f4_user_host as users
from tests import test_okx_finish_f4_host_cycle as old_cycle
from tests import test_okx_finish_f4_user_host as old_users


class MetadataSerializationTests(unittest.TestCase):
    def test_native_number_is_idempotent_exact_canonical_not_arbitrary_decimal_coercion(self):
        for original in (0,1,1.5,0.3,1e-9,64.082808,1795033501.093):
            decoded=strict_json(json.dumps(original))
            self.assertEqual(native_number(decoded,reason='number'),original)
            self.assertEqual(json.dumps(native_number(decoded,reason='number')),json.dumps(original))
        for bad in (True,False,'1.5',None,float('nan'),float('inf'),Decimal('NaN'),
                Decimal('sNaN'),Decimal('Infinity'),Decimal('1e9999'),
                Decimal('0.12345678901234567890123456789'),10**1000):
            with self.subTest(bad=str(bad)),self.assertRaisesRegex(ValueError,'number'):
                native_number(bad,reason='number')

    def test_original_host_terminal_accepts_actual_fractional_cpu_after_precise_json_read(self):
        reg,result,terminal=old_cycle.HostCycleEnvelopeTests().values()
        terminal['cpu_seconds_upper_bound']=64.082808
        loaded=strict_json(encoded(terminal))
        self.assertIs(type(loaded['cpu_seconds_upper_bound']),Decimal)
        self.assertIsNone(cycle.envelope(result,loaded,reg,registration_pin='r'*64,cid='d'*64))
        self.assertEqual(encoded(terminal),encoded(json.loads(encoded(terminal))))

    def test_terminal_original_basis_identity_and_nonpositive_caps_still_refuse(self):
        reg,result,terminal=old_cycle.HostCycleEnvelopeTests().values()
        for changes in (dict(cpu_seconds_upper_bound=0.0),dict(cpu_seconds_upper_bound=-1.5),
                dict(cpu_basis='FAKE'),dict(container_id='other')):
            with self.subTest(changes=changes),self.assertRaises(ValueError):
                cycle.envelope(result,strict_json(encoded(dict(terminal,**changes))),reg,
                    registration_pin='r'*64,cid='d'*64)

    def test_three_actual_user_shape_costs_survive_runner_store_and_root_read(self):
        for account in users.ENVIRONMENTS:
            p=old_users.params(*account);_,name=old_users.c.config(p,now=old_users.c.FINISH-600)
            original=old_users.modeled_result(p)
            original.update(cgroup_cpu_seconds=2.123456789,cpu_seconds=1.123456789,wall_seconds=2.25)
            raw=encoded(original);loaded=strict_json(raw);snapshot=deepcopy(loaded)
            checked=users.result(loaded,p,name=name)
            self.assertEqual(loaded,snapshot)  # no mutation of received proof
            self.assertEqual(checked,original)
            self.assertEqual(encoded(checked),raw)  # no Decimal -> string drift
            self.assertEqual(users.result(strict_json(encoded(checked)),p,name=name),original)

    def test_financial_fields_not_coerced_by_timing_cost_adapter(self):
        p=old_users.params();_,name=old_users.c.config(p,now=old_users.c.FINISH-600)
        value=strict_json(encoded(old_users.modeled_result(p)))
        price=Decimal('1234.12345678901234567890123456789')
        value['financial_metadata']={'price':price}
        checked=users.result(value,p,name=name)
        self.assertIs(type(checked['financial_metadata']['price']),Decimal)
        self.assertEqual(checked['financial_metadata']['price'],price)

    def test_precise_user_costs_do_not_bypass_original_caps_or_cgroup_relation(self):
        p=old_users.params();_,name=old_users.c.config(p,now=old_users.c.FINISH-600)
        value=old_users.modeled_result(p)
        for changes in (dict(cpu_seconds=old_users.c.CPU+5.01),dict(wall_seconds=181.5),
                dict(cgroup_cpu_seconds=0.1),dict(provider_requests=1)):
            with self.subTest(changes=changes),self.assertRaises(ValueError):
                users.result(strict_json(encoded(dict(value,**changes))),p,name=name)

    def test_invalid_user_numbers_preserve_original_value_error_and_reason(self):
        p=old_users.params();_,name=old_users.c.config(p,now=old_users.c.FINISH-600)
        for bad in (True,'1.5',Decimal('NaN'),Decimal('0.12345678901234567890123456789')):
            value=old_users.modeled_result(p);value['cpu_seconds']=bad
            with self.subTest(bad=str(bad)),self.assertRaisesRegex(
                    ValueError,'F4_HOST_USERS_ACTUAL_FINITE_COSTS') as caught:
                users.result(value,p,name=name)
            self.assertIs(type(caught.exception),ValueError)


if __name__=='__main__':unittest.main()
