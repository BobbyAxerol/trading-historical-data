"""Pure generated manifest chain, never real predecessor/user evidence."""
from copy import deepcopy
import hashlib
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from tests.test_storage_manifest import manifest
from tools.okx_overnight import f_finish_f2_admission as a
from tools.okx_overnight import n03_projection as n


def fixture():
    prefix='crypto/okx/nonbook_history/version=v1/snapshot=generated-not-market-data'
    previous=encoded(manifest());baseline=hashlib.sha256(previous).hexdigest()
    snapshot=dict(path=prefix+'/release.json',sha256='a'*64)
    catalogue=n.initial_catalogue(snapshot,path=prefix+'/snapshots.jsonl')[1]
    wheel=dict(path=prefix+'/primus_historical_market_data-0.1.0rc13-py3-none-any.whl',
        sha256='b'*64,version='0.1.0rc13')
    prepared=dict(snapshot_reference=snapshot,catalogue_reference=catalogue,wheel=wheel,cases=[{} for _ in range(6)])
    current=encoded(n.additive_manifest(manifest(),snapshot_reference=snapshot,
        catalogue_reference=catalogue,wheel=wheel,stamp='2026-11-16T00:00:00Z'))
    digest=hashlib.sha256(current).hexdigest()
    result=dict(manifest_sha256=digest,snapshot_reference=snapshot,reader_artifact=wheel,
        source_proof_verified=True,consumer_released=True,old_costs=deepcopy(a.predecessor.PRIOR),
        probes={key:dict(status=a.PROBE_STATUS,username=key.split('-')[1],queries=[{} for _ in range(6)])
            for key in a.PROBES})
    completion=dict(status='COMPLETE_RELEASE_ACTUAL_BOTH_USERS_PASS',failure=None,
        consumer_released=True,full_starts=1,container_starts=2,prior_budgets_reset=False,
        network_requests=0,raw_deleted=0,finished_epoch=a.predecessor.STARTED+3600,result=result,
        old_costs=deepcopy(a.predecessor.PRIOR))
    return previous,current,completion,dict(previous_sha256=baseline,manifest_sha256=digest),prepared,baseline


class F2AdmissionTests(unittest.TestCase):
    def check(self,values):
        return a.authenticated_projection(*values[:5],baseline_sha=values[5],now=a.predecessor.STARTED+7200)

    def test_only_expected_addition_matches_but_is_not_worker_admission(self):
        values=fixture();before=deepcopy(values);result=self.check(values)
        self.assertFalse(result['worker_started']);self.assertFalse(result['consumer_released'])
        self.assertEqual(values,before)

    def test_no_latest_manifest_or_initial_hash_repin(self):
        values=list(fixture());values[5]='c'*64
        with self.assertRaisesRegex(QualificationError,'INITIAL_MANIFEST'):self.check(values)
        values=list(fixture());values[3]['manifest_sha256']='c'*64
        with self.assertRaisesRegex(QualificationError,'CAS_CHAIN'):self.check(values)

    def test_failed_extra_full_or_unproved_user_receipt_refused(self):
        for change in (lambda c:c.update(failure={'reason':'example'}),lambda c:c.update(full_starts=2),
                lambda c:c.update(container_starts=3),lambda c:c.update(consumer_released=False),
                lambda c:c['result']['probes'].pop('endpoint-thanhvuong'),
                lambda c:c['result']['probes']['acl-bobby'].update(username='root')):
            values=list(fixture());change(values[2])
            with self.assertRaises(QualificationError):self.check(values)

    def test_other_dataset_change_is_not_approved_predecessor(self):
        import json
        values=list(fixture());changed=json.loads(values[1]);changed['datasets'][0]['source_report_reference']='changed'
        values[1]=encoded(changed);digest=hashlib.sha256(values[1]).hexdigest()
        values[2]['result']['manifest_sha256']=values[3]['manifest_sha256']=digest
        with self.assertRaisesRegex(QualificationError,'ONE_DATASET'):self.check(values)

    def test_live_observation_waits_without_reading_completed_receipts_or_adopting(self):
        state=dict(status='WAIT_A1_ACTUAL_RUNNING',observed_epoch=123.,container_id='a'*64,
            actual_state=dict(Pid=42),unit=dict(MainPID=43,ActiveState='active',SubState='running'))
        with patch.object(a.a,'observe_a1',return_value=state),patch.object(a.a,'document',
                side_effect=AssertionError('must not infer completed receipt')):
            result=a.inspect_predecessor()
        self.assertEqual(result['actual_pid'],42)
        self.assertFalse(result['worker_started']);self.assertFalse(result['manifest_adopted'])

    def test_reported_pass_cannot_hide_actual_failed_controller(self):
        state=dict(status='A1_REPORTED_RELEASE_REQUIRES_PREDECESSOR_AUTHENTICATION')
        raw='MainPID=0\nActiveState=failed\nSubState=failed\nResult=timeout\nExecMainStatus=0\n'
        with patch.object(a.a,'observe_a1',return_value=state),patch.object(a.subprocess,'check_output',
                return_value=raw),self.assertRaisesRegex(QualificationError,'ACTUAL_CONTROLLER'):
            a.inspect_predecessor()


if __name__=='__main__':unittest.main()
