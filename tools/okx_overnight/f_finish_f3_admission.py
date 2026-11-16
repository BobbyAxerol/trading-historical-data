"""Authenticate exact A1 -> F2 success before F3; never adopt latest state.

No launch, reservation, user grant or manifest write. Historical pure audits
use actual recorded timely completion; this does not extend any old packet.
Current host/CID/ledger gates are independently required before a F3 worker.
"""
import hashlib
import json
import math
import time

from collectors.okx.venue_bars import require
from collectors.okx.snapshot_catalog import project_advance
from loaders.okx_venue import OHLCV_ID,CONTRACT
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f2_admission as a1,f_finish_f2_control as c2
from tools.okx_overnight import f_finish_direction_a as direction
from tools.okx_overnight import f_finish_f2_runtime as r2,f_finish_f2_release as release

PROBES={mode+'-'+user for mode in ('shadow','post') for user in ('bobby','thanhvuong')}


def canonical_bytes(value):
    return (json.dumps(value,indent=2,sort_keys=True)+'\n').encode('utf-8')


def projection(previous_raw,current_raw,reg,prepared,released,cas,completion,*,now):
    require(all(type(raw) is bytes and 0<len(raw)<=4*1024**2 for raw in (previous_raw,current_raw))
        and hashlib.sha256(previous_raw).hexdigest()==reg['manifest_sha256'],
        'F3_ADMIT_ORIGINAL_A1_PREIMAGE_NOT_LATEST_REPIN')
    previous,current=map(json.loads,(previous_raw,current_raw))
    require(completion.get('status')=='F2_RELEASE_ACTUAL_BOTH_USERS_PASS'
        and completion.get('failure') is None
        and all(completion.get(k) is True for k in
            ('consumer_released','actual_terminal_known','reservation_settled','published_manifest'))
        and completion.get('old_budgets_reset') is False
        and type(completion.get('provider_requests')) is type(completion.get('raw_deleted')) is int
        and completion['provider_requests']==completion['raw_deleted']==0
        and type(completion.get('finished_epoch')) in (int,float)
        and math.isfinite(completion['finished_epoch'])
        and reg['worker_started_epoch']<=completion['finished_epoch']<=min(now,reg['publication_deadline_epoch'],f.DEADLINE),
        'F3_ADMIT_ACTUAL_TIMELY_SETTLED_SUCCESS_ONLY')
    current_sha=hashlib.sha256(current_raw).hexdigest()
    require(cas==dict(previous_sha256=reg['manifest_sha256'],manifest_sha256=current_sha)
        and released.get('status')=='F2_ACTUAL_BOTH_USERS_RELEASE_PASS'
        and released.get('consumer_released') is released.get('source_proof_verified') is True
        and released.get('manifest_sha256')==prepared.get('proposed_manifest_sha256')==current_sha
        and released.get('snapshot_reference')==prepared.get('snapshot_reference')
        and released.get('published_reader')==prepared.get('reader'),
        'F3_ADMIT_EXACT_APPROVED_F2_CAS_AND_QUALIFIED_READER')
    probes=released.get('probes')
    require(type(probes) is dict and set(probes)==PROBES,'F3_ADMIT_BOTH_USERS_BOTH_MANIFEST_VIEWS')
    for name,value in probes.items():
        mode,user=name.split('-')
        require(value.get('status')=='ACTUAL_F2_USER_PROBE_PASS_NOT_PUBLICATION'
            and value.get('username')==user and value.get('mode')==mode
            and type(value.get('queries')) is list and len(value['queries'])==6
            and value.get('environment_changed') is False and value.get('manifest_changed') is False,
            'F3_ADMIT_ORIGINAL_EXACT_REAL_USER_RECEIPTS')
    expected=project_advance(previous,dataset_id=OHLCV_ID,contract=CONTRACT,
        expected_current_sha256=reg['old_ohlcv_reference']['sha256'],
        next_reference=prepared['snapshot_reference'],catalog_reference=prepared['catalogue_reference'],
        catalog_evidence=prepared['catalogue_evidence'],stamp=current['updated_at'])
    require(expected==current,'F3_ADMIT_ONLY_APPROVED_VENUE_ADVANCE_NO_EXTERNAL_MANIFEST_DRIFT')
    return dict(status='F3_AUTHENTICATED_F2_PROJECTION_REQUIRES_ACTUAL_HOST_CHAIN',
        manifest_sha256=current_sha,predecessor_manifest_sha256=reg['manifest_sha256'],
        consumer_released=False,worker_started=False)


def preimage(reg):
    """Explicit ancestry: exact F baseline OR genuine successful A1 CAS."""
    if reg.get('predecessor',{}).get('status')==direction.STATUS:
        require(reg['predecessor']['approval_sha256']==direction.approval(),
            'F3_ADMIT_SAME_EXPLICIT_DIRECTION_A_APPROVAL')
        facts=direction.inspect_retained()
        require(all(reg['predecessor'].get(key)==value for key,value in facts.items()),
            'F3_ADMIT_ORIGINAL_RETAINED_FAILURE_NOT_FAKE_A1_SUCCESS')
        require(reg['predecessor'].get('baseline_approval_sha256')==
            direction.baseline.approval(reg['predecessor']['approval_sha256']),
            'F3_ADMIT_SAME_EXACT_NEW_BASELINE_APPROVAL')
        a1_raw=direction.baseline.saved()
        direction.exact_baseline(a1_raw,a1_raw)
    else:
        require(reg.get('predecessor',{}).get('status')==
            'F2_AUTHENTICATED_APPROVED_A1_SUCCESSOR_NOT_WORKER_ADMISSION',
            'F3_ADMIT_KNOWN_APPROVED_PREDECESSOR_MODE')
        a1_raw=canonical_bytes(a.document(a.A1/'publication/work/proposed-manifest.json'))
        a1.authenticated_projection(a.read(a.RUN/'baseline-manifest.json'),a1_raw,
            a.document(a.A1/'completion.json'),a.document(a.A1/'publication/cas.json'),
            a.document(a.A1/'publication/prepared.json'),baseline_sha=f.BASELINE,now=time.time())
    return a1_raw


def inspect_predecessor():
    """Read ONLY settled receipts, actual exact CIDs and frozen source/config."""
    c2.clean_prior();a.frozen_a1();config=c2.checked_config()
    complete=a.document(r2.RUN/'completion.json')
    require(complete.get('status')=='F2_RELEASE_ACTUAL_BOTH_USERS_PASS'
        and complete.get('failure') is None,'F3_ADMIT_F2_NOT_SUCCESSFULLY_TERMINAL')
    reg=a.document(r2.RUN/'control/worker-registration.json')
    a1_raw=preimage(reg)
    reg['registration_sha256']=hashlib.sha256(a.read(r2.RUN/'control/worker-registration.json')).hexdigest()
    require(reg['source_zip_sha256']==config['source_zip_sha256']
        and reg['source_sha256']==config['source_sha256']
        and reg['predecessor']['a1_completion_sha256']==hashlib.sha256(a.read(a.A1/'completion.json')).hexdigest()
        and reg['manifest_sha256']==hashlib.sha256(a1_raw).hexdigest(),
        'F3_ADMIT_ORIGINAL_FROZEN_F2_AND_A1_BINDINGS')
    cid=a.document(r2.RUN/'launch.json')['container_id'];actual=c2.inspect(cid)
    # Audit the actual successful past release timestamp, not a renewed F2
    # execution authority. The NEW F3 still has its own current deadline/lease.
    release.settled_result(reg,a.document(r2.RUN/'out/result.json'),actual,cid=cid,
        now=complete['finished_epoch'])
    prepared=a.document(r2.RUN/'publication/prepared.json');released=a.document(r2.RUN/'publication/released.json')
    current_raw=a.read(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    result=projection(a1_raw,current_raw,reg,prepared,released,
        a.document(r2.RUN/'publication/cas.json'),complete,now=time.time())
    for name in PROBES:
        require(a.document(r2.RUN/'publication'/(name+'-receipt.json'))==released['probes'][name],
            'F3_ADMIT_ORIGINAL_USER_RECEIPT_FILES_NOT_RELABELED')
    with __import__('sqlite3').connect((a.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        row=db.execute('SELECT state,source_sha FROM reservations WHERE token=?',
            (reg['f_reservation_token'],)).fetchone()
        require(row==('PASS',config['source_zip_sha256']),'F3_ADMIT_ORIGINAL_F2_LEDGER_SETTLED_PASS')
    return dict(result,status='F3_ACTUAL_SUCCESSFUL_F2_PREDECESSOR_NOT_F3_WORKER_ADMISSION',
        predecessor_receipt_sha256=hashlib.sha256(a.read(r2.RUN/'completion.json')).hexdigest(),
        actual_container_id=cid,observed_epoch=time.time(),manifest_adopted=False)
