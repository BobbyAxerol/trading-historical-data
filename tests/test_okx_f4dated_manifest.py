"""Tiny generated fixtures; no real ledgers, payloads or network."""
import copy
import hashlib
import json
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4dated_manifest as bridge, f4full_manifest as metadata
from tests.test_okx_f4dated_authority import read_receipt
from tools.okx_overnight.f_finish_budget import Refused


def encoded(value): return (json.dumps(value,indent=2,sort_keys=True)+'\n').encode()


def fixture():
    audit=encoded(dict(status='pass',dataset='binance_daily_matrix',errors=[]))
    old={k:None for k in metadata.ROOT_KEYS}
    old.update(status='pass',updated_at='2026-11-25T01:12:37+00:00',
        datasets=[dict(dataset_id=name) for name in metadata.IDS])
    old['datasets'][5].update({k:None for k in metadata.AUDIT_KEYS if k!='dataset_id'})
    old['datasets'][5]['audit_sha256']='1'*64
    new=copy.deepcopy(old);new['updated_at']='2026-11-26T01:12:32+00:00'
    new['datasets'][5]['audit_sha256']=hashlib.sha256(audit).hexdigest()
    return encoded(old),encoded(new),audit


class DatedManifestTests(unittest.TestCase):
    def check(self,old,new,audit):
        original,current,source=fixture()
        with patch.multiple(bridge,OLD=metadata.sha(original),READ=metadata.sha(current),AUDIT=metadata.sha(source)):
            return bridge.compare(old,new,audit,now_ms=1795665600000)

    def test_exact_two_fields_pass(self):
        report=self.check(*fixture())
        self.assertFalse(report['canonical_manifest_written'])
        self.assertFalse(report['financial_reservations_updated'])

    def test_different_current_hash_is_not_latest(self):
        old,new,audit=fixture()
        with self.assertRaises(Refused):self.check(old,new+b' ',audit)

    def test_wrong_audit_bytes_refuse(self):
        old,new,audit=fixture()
        with self.assertRaises(Refused):self.check(old,new,audit+b' ')

    def test_okx_change_rejected_even_if_other_pins_match(self):
        old,new,audit=fixture();value=json.loads(new)
        value['datasets'][-1]['dataset_id']='unapproved'
        changed=encoded(value)
        with patch.multiple(bridge,OLD=metadata.sha(old),READ=metadata.sha(changed),AUDIT=metadata.sha(audit)):
            with self.assertRaises(Refused):bridge.compare(old,changed,audit,now_ms=1795665600000)

    def test_unrelated_field_drift_rejected(self):
        old,new,audit=fixture();value=json.loads(new);value['storage']='changed'
        changed=encoded(value)
        with patch.multiple(bridge,OLD=metadata.sha(old),READ=metadata.sha(changed),AUDIT=metadata.sha(audit)):
            with self.assertRaises(Refused):bridge.compare(old,changed,audit,now_ms=1795665600000)

    def test_failed_audit_not_accepted(self):
        old,new,_=fixture();audit=encoded(dict(status='fail'))
        value=json.loads(new);value['datasets'][5]['audit_sha256']=metadata.sha(audit);new=encoded(value)
        with patch.multiple(bridge,OLD=metadata.sha(old),READ=metadata.sha(new),AUDIT=metadata.sha(audit)):
            with self.assertRaises(Refused):bridge.compare(old,new,audit,now_ms=1795665600000)

    def test_typed_immutable_receipt(self):
        self.assertEqual(bridge.validate(read_receipt()),read_receipt())
        for key,value in [('native_starts',False),('provider_requests',1),
                          ('financial_reservations_updated',True),('read_manifest_sha256','0'*64)]:
            receipt=read_receipt();receipt[key]=value
            with self.assertRaises(Refused):bridge.validate(receipt)

    def test_future_or_backward_metadata_refused(self):
        old,new,audit=fixture()
        with patch.multiple(bridge,OLD=metadata.sha(old),READ=metadata.sha(new),AUDIT=metadata.sha(audit)):
            with self.assertRaises(Refused):bridge.compare(old,new,audit,now_ms=1)


if __name__=='__main__':unittest.main()
