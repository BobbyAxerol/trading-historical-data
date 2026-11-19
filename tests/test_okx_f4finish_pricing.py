"""Modeled maxima/receipt tests only, no original DB/data or qualification."""
from decimal import Decimal
import unittest
from unittest.mock import patch

from tools.okx_overnight import f4finish_pricing as p


class Pricing(unittest.TestCase):
    def records(self):
        maximum={k:dict(cpu_seconds=Decimal('1'),wall_seconds=Decimal('1'),rchar_bytes=1024)
            for k in ('minute','open_interest','daily')}
        core={k:dict(cpu_seconds=Decimal('1'),wall_seconds=Decimal('1'),rchar_bytes=1024)
            for k in ('index','funding','borrow','trades')}
        density=dict(payload=dict(measured=[dict(wall_seconds=100)]))
        return maximum,core,density

    def test_distinct_mode_maxima_keep_old_hash_users_and_margin(self):
        maximum,core,density=self.records()
        with patch.object(p.old,'_metrics',side_effect=[maximum,core]):
            values=p.mode_prices([], 'a'*64,density)
        venue=values['venue'];rest=values['eth-rest'];archive=values['eth-archive']
        self.assertEqual(venue['worker']['requests'],2*123)
        self.assertEqual(rest['worker']['requests'],2*82)
        self.assertEqual(archive['transaction']['requests'],0)
        self.assertEqual(venue['worker']['wall_millis'],2*(100000+26000+120000+1200000))
        self.assertGreater(venue['transaction']['cpu_millis']-venue['worker']['cpu_millis'],920000)
        self.assertGreater(rest['transaction']['read_bytes'],rest['worker']['read_bytes'])
        self.assertNotEqual(rest,venue)
        self.assertEqual(set(values),{'venue','eth-rest','eth-archive'})

    def test_margin_is_once_on_each_term_without_clock_clamp(self):
        result=p.price(dict(cpu_millis=100,wall_millis=3000000),dict(cpu_millis=200))
        self.assertEqual(result['cpu_millis'],600)
        self.assertEqual(result['wall_millis'],6000000)
        for value in ({'cpu_millis':True},{'cpu_millis':-1},{'unknown':1}):
            with self.subTest(value=value),self.assertRaises(Exception):p.price(value)

    def test_pricing_does_not_start_measurement_or_market(self):
        import ast
        from pathlib import Path
        text=Path(p.__file__).read_text()
        tree=ast.parse(text)
        self.assertFalse(any(isinstance(node,ast.Import) and any(a.name in ('subprocess','requests')
            for a in node.names) for node in ast.walk(tree)))
        self.assertNotIn('finite.reserve(',text)
        self.assertNotIn('systemctl',text)


if __name__=='__main__':unittest.main()
