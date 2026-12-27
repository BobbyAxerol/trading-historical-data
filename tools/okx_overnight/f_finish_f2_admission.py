"""Authenticate ONLY the successful approved A1 predecessor for F2.

No source/manifest update, publisher, reservation or launch. Generated pure
projection tests are not actual A1/worker/user/publication evidence.
"""
import hashlib
import math
import subprocess
import time

from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import a1_complete as predecessor
from tools.okx_overnight import f_finish_direction_a as direction
from tools.okx_overnight.n03_projection import additive_manifest
from tools.okx_overnight.v06_audit_runtime import control_json

PROBE_STATUS='ACTUAL_A1_COMPLETE_USER_PROBE_PASS_NOT_PUBLICATION'
PROBES={mode+'-'+user for mode in ('acl','endpoint') for user in ('bobby','thanhvuong')}


def authenticated_projection(previous_raw,current_raw,completion,cas,prepared,*,baseline_sha,now):
    """Pure exact additive projection, NOT proof of real container/user IO."""
    require(all(type(raw) is bytes and 0<len(raw)<=4*1024**2 for raw in (previous_raw,current_raw))
        and hashlib.sha256(previous_raw).hexdigest()==baseline_sha,'F2_ADMIT_EXACT_INITIAL_MANIFEST')
    previous,current=control_json(previous_raw),control_json(current_raw)
    result=completion.get('result',{})
    require(completion.get('status')=='COMPLETE_RELEASE_ACTUAL_BOTH_USERS_PASS'
        and completion.get('failure') is None and completion.get('consumer_released') is True
        and type(completion.get('full_starts')) is int and completion['full_starts']==1
        and type(completion.get('container_starts')) is int and completion['container_starts']==2
        and completion.get('prior_budgets_reset') is False
        and type(completion.get('network_requests')) is type(completion.get('raw_deleted')) is int
        and completion['network_requests']==completion['raw_deleted']==0
        and completion.get('old_costs')==result.get('old_costs')==predecessor.PRIOR
        and type(completion.get('finished_epoch')) in (int,float)
        and math.isfinite(completion['finished_epoch'])
        and predecessor.STARTED<=completion['finished_epoch']<=min(now,predecessor.DEADLINE)
        and result.get('source_proof_verified') is result.get('consumer_released') is True,
        'F2_ADMIT_SUCCESSFUL_APPROVED_A1_ONLY')
    current_sha=hashlib.sha256(current_raw).hexdigest()
    require(cas==dict(previous_sha256=baseline_sha,manifest_sha256=current_sha)
        and result.get('manifest_sha256')==current_sha
        and result.get('snapshot_reference')==prepared.get('snapshot_reference')
        and result.get('reader_artifact')==prepared.get('wheel'),
        'F2_ADMIT_AUTHENTICATED_CAS_CHAIN_NOT_LATEST_REPIN')
    probes=result.get('probes',{})
    require(isinstance(probes,dict) and set(probes)==PROBES
        and isinstance(prepared.get('cases'),list) and len(prepared['cases'])==6
        and all(isinstance(value,dict) and value.get('status')==PROBE_STATUS
            and value.get('username')==key.split('-')[1]
            and isinstance(value.get('queries'),list) and len(value['queries'])==6
            for key,value in probes.items()),'F2_ADMIT_BOTH_REAL_USERS_SHADOW_AND_POST_CAS_RECEIPTS')
    expected=additive_manifest(previous,snapshot_reference=prepared['snapshot_reference'],
        catalogue_reference=prepared['catalogue_reference'],wheel=prepared['wheel'],stamp=current['updated_at'])
    require(expected==current,'F2_ADMIT_ONLY_EXPECTED_ONE_DATASET_ADDITION')
    return dict(status='A1_ADDITIVE_MANIFEST_PROJECTION_MATCH_REQUIRES_ACTUAL_CHAIN',
        previous_manifest_sha256=baseline_sha,manifest_sha256=current_sha,
        consumer_released=False,worker_started=False)


def inspect_predecessor():
    """Fresh actual A1/container/unit + immutable full/result/CAS/user chain.

    A live A1 is a verified WAIT, not failure or permission to restart. No
    receipt filename alone grants acceptance and external drift never repins.
    """
    state=a.observe_a1()
    if state['status'] in {'WAIT_A1_ACTUAL_RUNNING','WAIT_A1_CONTROLLER_PUBLICATION'}:
        return dict(status=state['status'],observed_epoch=state['observed_epoch'],
            actual_container_id=state['container_id'],actual_pid=state['actual_state']['Pid'],
            unit=state['unit'],worker_started=False,manifest_adopted=False)
    if state['status']=='BLOCKED_A1_FAILED_NO_NEW_START':
        return direction.inspect_predecessor()
    require(state['status']=='A1_REPORTED_RELEASE_REQUIRES_PREDECESSOR_AUTHENTICATION',
        'F2_ADMIT_A1_NOT_SETTLED_SUCCESS_NO_NEW_START')
    raw=subprocess.check_output(['sudo','-n','systemctl','show',a.A1_UNIT,'-p','MainPID',
        '-p','ActiveState','-p','SubState','-p','Result','-p','ExecMainStatus'],text=True,timeout=20)
    unit=dict(line.split('=',1) for line in raw.splitlines())
    require(unit==dict(MainPID='0',ActiveState='inactive',SubState='dead',Result='success',ExecMainStatus='0'),
        'F2_ADMIT_ACTUAL_CONTROLLER_CLEAN_TERMINAL_NOT_ONLY_STATE_FILE')
    frozen=a.frozen_a1();activation=a.document(a.RUN/'activation.json')
    require(hashlib.sha256(a.read(a.A1/'registration.json')).hexdigest()==
        activation['config']['a1_registration_sha256'],'F2_ADMIT_ORIGINAL_A1_REGISTRATION')
    full=a.document(a.A1/'full/terminal.json');predecessor.accepted(full)
    settled=a.document(a.A1/'full-completion.json')
    require(settled['status']=='COMPLETE_FULL_ACTUALLY_SETTLED_PASS'
        and settled['container_id']==a.A1_CID and settled['full_starts']==1
        and settled['source_zip_sha256']==frozen['source_zip_sha256']==full['source_zip_sha256']
        and settled['terminal_sha256']==hashlib.sha256(a.read(a.A1/'full/terminal.json')).hexdigest()
        and settled['actual_sha256']==hashlib.sha256(a.read(a.A1/'full-actual-terminal.json')).hexdigest()
        and a.document(a.A1/'full-actual-terminal.json')['State']==state['actual_state']
        and state['completion']['full_worker']==full,'F2_ADMIT_GENUINE_ACTUAL_FULL_CHAIN')
    prepared=a.document(a.A1/'publication/prepared.json')
    for name in PROBES:
        require(a.document(a.A1/'publication'/(name+'-receipt.json'))==state['completion']['result']['probes'][name],
            'F2_ADMIT_ORIGINAL_REAL_USER_RECEIPT_BYTES')
    projection=authenticated_projection(a.read(a.RUN/'baseline-manifest.json'),
        a.read(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json'),state['completion'],
        a.document(a.A1/'publication/cas.json'),prepared,baseline_sha=f.BASELINE,now=time.time())
    return dict(projection,status='F2_AUTHENTICATED_APPROVED_A1_SUCCESSOR_NOT_WORKER_ADMISSION',
        source_zip_sha256=frozen['source_zip_sha256'],actual_container_id=a.A1_CID,
        full_terminal_sha256=settled['terminal_sha256'],
        a1_completion_sha256=hashlib.sha256(a.read(a.A1/'completion.json')).hexdigest(),
        observed_epoch=time.time(),manifest_adopted=False,worker_started=False)
