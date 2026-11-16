"""Explicit owner-approved independent F ancestry; never A1 recovery.

Bounded control facts only. No payload IO, launch, ledger, CAS or latest pin.
The old successful predecessor path remains separately authenticated.
"""
import hashlib
import math
import subprocess
import time

from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_baseline_c11 as baseline

STATUS='F2_APPROVED_DIRECTION_A_BASELINE_NOT_WORKER_ADMISSION'
DOCUMENT='OKX_F_DIRECTION_A_APPROVED_20261116.md'
CONFIG_NAME='okx_finish_f2_direction_a_20261116.json'
PINS={
    'completion.json':'7d2a79489c654d092becd297805fc25fa29e3c8bdebfabbbc6d31f78e910a675',
    'full/terminal.json':'fffa054b92f4af4e303018f90c2e685a23eaf1d51a3336212419c6a19b9c270d',
}
FAILURE_UNIT=dict(MainPID='0',ActiveState='failed',SubState='failed',Result='exit-code',ExecMainStatus='1')


def retained_actual(state,unit,completion,full):
    """Pure exact *failure* authentication, not a successful release receipt."""
    require(state.get('Status')=='exited' and type(state.get('ExitCode')) is int
        and state['ExitCode']==1 and type(state.get('Pid')) is int and state['Pid']==0
        and all(state.get(key) is False for key in ('Running','OOMKilled','Dead','Paused','Restarting'))
        and state.get('Error')==''
        and state.get('StartedAt')=='2026-11-15T08:28:41.471492527Z'
        and state.get('FinishedAt')=='2026-11-15T19:50:31.372107128Z'
        and unit==FAILURE_UNIT,'F_A_ACTUAL_EXACT_FAILED_TERMINAL_NOT_LIVE_OR_UNKNOWN')
    require(completion.get('status')=='COMPLETE_STOP_RETAINED'
        and completion.get('consumer_released') is False and completion.get('result') is None
        and type(completion.get('full_starts')) is int and completion['full_starts']==1
        and completion.get('prior_budgets_reset') is False and completion.get('full_worker')==full
        and full.get('status')=='A1_COMPLETE_STOP_RETAINED'
        and full.get('consumer_released') is False and full.get('result') is None
        and full.get('failure',{}).get('type')=='OutOfMemoryException'
        and full.get('failure',{}).get('stage')=='FORWARD_RECONCILIATION',
        'F_A_FAILED_OUTPUT_RETAINED_NOT_ACCEPTED_OR_PUBLISHED')
    return dict(a1_disposition='BLOCKED_RETAINED',a1_retry_authorized=False,
        failed_output_accepted=False,a1_completion_sha256=PINS['completion.json'],
        full_terminal_sha256=PINS['full/terminal.json'])


def receipts():
    values={}
    for name,pin in PINS.items():
        raw=a.read(a.A1/name)
        require(hashlib.sha256(raw).hexdigest()==pin,'F_A_ORIGINAL_FAILED_RECEIPT_BYTES_UNCHANGED')
        values[name]=__import__('json').loads(raw)
    return values['completion.json'],values['full/terminal.json']


def unit():
    raw=subprocess.check_output(['sudo','-n','systemctl','show',a.A1_UNIT,'-p','MainPID',
        '-p','ActiveState','-p','SubState','-p','Result','-p','ExecMainStatus'],text=True,timeout=20)
    return dict(line.split('=',1) for line in raw.splitlines())


def inspect_retained():
    state=a.observe_a1()
    require(state['status']=='BLOCKED_A1_FAILED_NO_NEW_START' and state['restart_count']==0,
        'F_A_ONLY_EXACT_RETAINED_A1_FAILURE')
    completion,full=receipts();result=retained_actual(state['actual_state'],unit(),completion,full)
    activation=a.document(a.RUN/'activation.json');frozen=a.frozen_a1()
    require(hashlib.sha256(a.read(a.A1/'registration.json')).hexdigest()==
        activation['config']['a1_registration_sha256'],'F_A_ORIGINAL_A1_REGISTRATION')
    return dict(result,actual_container_id=a.A1_CID,source_zip_sha256=frozen['source_zip_sha256'])


def exact_baseline(previous_raw,current_raw):
    require(all(type(value) is bytes and 0<len(value)<=4*1024**2 for value in (previous_raw,current_raw))
        and previous_raw==current_raw and hashlib.sha256(previous_raw).hexdigest()==baseline.PIN,
        'F_A_EXACT_INITIAL_BASELINE_NO_LATEST_OR_FAILED_A1_REPIN')
    return baseline.PIN


def approval():
    """Require committed amendment and immutable private owner-direction record."""
    raw=a.read(a.REPO/DOCUMENT)
    committed=subprocess.check_output(['git','show','HEAD:'+DOCUMENT],cwd=a.REPO,timeout=20)
    require(raw==committed,'F_A_OWNER_AMENDMENT_ALREADY_COMMITTED')
    receipt=a.document(a.RUN/'direction-a-owner-approval-20261116.json')
    require(receipt.get('status')=='OWNER_APPROVED_F_DIRECTION_A_NOT_A1_RECOVERY'
        and receipt.get('decision_commit')=='2210711'
        and receipt.get('document_sha256')==hashlib.sha256(raw).hexdigest()
        and receipt.get('baseline_manifest_sha256')==f.BASELINE
        and receipt.get('f_policy_sha256')==f.policy_sha()
        and receipt.get('deadline_epoch')==f.DEADLINE
        and receipt.get('new_a1_starts')==0 and receipt.get('old_budgets_reset') is False
        and type(receipt.get('approved_record_epoch')) in (int,float)
        and math.isfinite(receipt['approved_record_epoch'])
        and f.ACTIVATED<=receipt['approved_record_epoch']<=time.time()<f.DEADLINE,
        'F_A_EXACT_APPROVAL_AND_UNCHANGED_F_AUTHORITY')
    return hashlib.sha256(a.read(a.RUN/'direction-a-owner-approval-20261116.json')).hexdigest()


def inspect_predecessor():
    approval_sha=approval();facts=inspect_retained()
    baseline_approval_sha=baseline.approval(approval_sha)
    pin=exact_baseline(baseline.saved(),
        a.read(a.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))
    return dict(facts,status=STATUS,manifest_sha256=pin,approval_sha256=approval_sha,
        baseline_approval_sha256=baseline_approval_sha,original_f_baseline_sha256=f.BASELINE,
        observed_epoch=time.time(),manifest_adopted=False,worker_started=False)
