"""Generated exact predecessor chain; never actual worker/user evidence."""
from copy import deepcopy
import hashlib
import json
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.snapshot_catalog import project_advance
from loaders.okx_snapshot_catalog import FORMAT
from tests.test_storage_manifest import manifest
from tools.okx_overnight import f_finish_f3_admission as p


def fixture():
    previous=manifest();previous['storage']['supported_loader_contract_versions'].append(p.CONTRACT)
    old={'path':'retained/old.json','sha256':'a'*64};new={'path':'f2/new.json','sha256':'b'*64}
    template=deepcopy(previous['datasets'][0]);template.update(dataset_id=p.OHLCV_ID,
        supported_loader_contract_versions=[p.CONTRACT],release_index_reference=old,
        reader_artifact_reference={'path':'retained/old.whl','sha256':'e'*64})
    previous['datasets'].append(template)
    raw=p.canonical_bytes(previous);before=hashlib.sha256(raw).hexdigest()
    catalogue={'path':'f2/catalogue.jsonl','sha256':'c'*64,'bytes':1234,'entries':2,'format':FORMAT}
    evidence=dict(catalogue,status='PRIVATE_CATALOG_ONLY_NOT_DATA_ACCEPTANCE',
        input_manifest_semantic_sha256=hashlib.sha256(json.dumps(previous,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
        previous_reference=old,next_reference=new,dataset_id=p.OHLCV_ID,contract=p.CONTRACT,
        all_prior_references_retained=True)
    current=project_advance(previous,dataset_id=p.OHLCV_ID,contract=p.CONTRACT,
        expected_current_sha256=old['sha256'],next_reference=new,catalog_reference=catalogue,
        catalog_evidence=evidence,stamp='2026-11-16T12:00:00Z')
    after=p.canonical_bytes(current);digest=hashlib.sha256(after).hexdigest()
    reg=dict(manifest_sha256=before,worker_started_epoch=p.f.ACTIVATED+100,
        publication_deadline_epoch=p.f.ACTIVATED+27*3600,old_ohlcv_reference=old)
    prepared=dict(snapshot_reference=new,catalogue_reference=catalogue,catalogue_evidence=evidence,
        proposed_manifest_sha256=digest,reader={'reference':template['reader_artifact_reference']})
    probes={key:dict(status='ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION',mode=key.split('-')[0],
        username=key.split('-')[1],queries=[{}]*6,environment_changed=False,manifest_changed=False)
        for key in p.PROBES}
    released=dict(status='F2_ACTUAL_BOTH_USERS_RELEASE_PASS',consumer_released=True,source_proof_verified=True,
        manifest_sha256=digest,snapshot_reference=new,published_reader=prepared['reader'],probes=probes)
    complete=dict(status='F2_RELEASE_ACTUAL_BOTH_USERS_PASS',failure=None,consumer_released=True,
        actual_terminal_known=True,reservation_settled=True,published_manifest=True,
        old_budgets_reset=False,provider_requests=0,raw_deleted=0,finished_epoch=p.f.ACTIVATED+3600)
    return [raw,after,reg,prepared,released,dict(previous_sha256=before,manifest_sha256=digest),complete]


class AdmissionTests(unittest.TestCase):
    def check(self,items):return p.projection(*items,now=p.f.ACTIVATED+28*3600)

    def test_completed_historical_gate_does_not_renew_old_f2_execution(self):
        result=self.check(fixture())
        self.assertFalse(result['worker_started']);self.assertFalse(result['consumer_released'])

    def test_unknown_failed_or_unsettled_terminal_cannot_pass(self):
        for changed in (dict(failure={'reason':'retained'}),dict(actual_terminal_known=False),
                dict(reservation_settled=False),dict(published_manifest=False),dict(old_budgets_reset=True),
                dict(finished_epoch=p.f.DEADLINE+1),dict(finished_epoch=float('nan'))):
            args=fixture();args[-1].update(changed)
            with self.subTest(change=changed),self.assertRaises(QualificationError):self.check(args)

    def test_wrong_preimage_or_external_manifest_not_silently_adopted(self):
        for mode in ('preimage','target','cas','reader'):
            args=fixture()
            if mode=='preimage':args[2]['manifest_sha256']='0'*64
            elif mode=='target':args[4]['manifest_sha256']='0'*64
            elif mode=='cas':args[5]['previous_sha256']='0'*64
            else:args[4]['published_reader']={'reference':{'path':'other.whl','sha256':'0'*64}}
            with self.subTest(mode=mode),self.assertRaises(QualificationError):self.check(args)

    def test_original_all_four_real_user_receipts_required_not_a_self_declared_pass(self):
        for mode in ('missing','wrong_user','changed_env','query_count'):
            args=fixture();probes=args[4]['probes']
            if mode=='missing':probes.pop('post-thanhvuong')
            elif mode=='wrong_user':probes['post-thanhvuong']['username']='root'
            elif mode=='changed_env':probes['post-bobby']['environment_changed']=True
            else:probes['shadow-bobby']['queries']=[]
            with self.subTest(mode=mode),self.assertRaises(QualificationError):self.check(args)

    def test_matching_external_hashes_do_not_hide_unrelated_dataset_change(self):
        args=fixture();value=json.loads(args[1]);value['datasets'][0]['source_report_reference']='external'
        args[1]=p.canonical_bytes(value);pin=hashlib.sha256(args[1]).hexdigest()
        args[3]['proposed_manifest_sha256']=args[4]['manifest_sha256']=args[5]['manifest_sha256']=pin
        with self.assertRaisesRegex(QualificationError,'VENUE_ADVANCE'):self.check(args)


if __name__=='__main__':unittest.main()
