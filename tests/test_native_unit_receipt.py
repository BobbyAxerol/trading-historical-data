import json
import unittest
from tools.okx_overnight.native_unit_receipt import parse

class NativeReceiptTests(unittest.TestCase):
    def raw(self,body=None,unit='unit.service',exit=0):
        body=body or json.dumps({'status':'ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION','cpu':2})
        return ('Running as unit: '+unit+'\n'+body+'\nFinished with result: success\n'
            'Main processes terminated with: code=exited/status='+str(exit)+'\n'
            'Service runtime: 2s\nCPU time consumed: 2s\n').encode()

    def test_actual_systemd_trailer_not_json(self):
        self.assertEqual(parse(self.raw(),unit='unit.service')['cpu'],2)

    def test_wrong_unit_refused(self):
        with self.assertRaises(ValueError):parse(self.raw(),unit='different.service')

    def test_failed_terminal_refused(self):
        with self.assertRaises(ValueError):parse(self.raw(exit=1),unit='unit.service')

    def test_duplicate_receipt_refused(self):
        body=json.dumps({'status':'ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION'})
        with self.assertRaises(ValueError):parse(self.raw(body+'\n'+body),unit='unit.service')

    def test_duplicate_json_keys_refused(self):
        with self.assertRaises(ValueError):
            parse(self.raw('{"status":"x","status":"ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION"}'),unit='unit.service')

    def test_no_success_relabel(self):
        with self.assertRaises(ValueError):parse(self.raw('{"status":"FAIL"}'),unit='unit.service')

    def test_unstructured_log_refused(self):
        with self.assertRaises(ValueError):parse(b'CPU time consumed: 2s\n',unit='unit.service')

if __name__=='__main__':unittest.main()
