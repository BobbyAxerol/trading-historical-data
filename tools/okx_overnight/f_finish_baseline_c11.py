"""Exact owner-approved preimage; original F policy/baseline never mutates."""
from copy import deepcopy
import hashlib
import json
import math
import subprocess
import time

from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f

PIN='c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f'
DOCUMENT='OKX_F_EXACT_C11_BASELINE_APPROVED_20261116.md'
SAVED='direction-a-approved-c11-baseline-20261116.json'
RECEIPT='direction-a-exact-c11-owner-approval-20261116.json'
AUDIT='916114013941393206ea5995fd93032d34e19208b9dce09b1b30f879d11aab27'


def transition(original_raw,approved_raw):
    require(all(type(raw) is bytes and 0<len(raw)<=4*1024**2 for raw in (original_raw,approved_raw))
        and hashlib.sha256(original_raw).hexdigest()==f.BASELINE
        and hashlib.sha256(approved_raw).hexdigest()==PIN,'F_C11_EXACT_OLD_AND_NEW_PINS_NOT_LATEST')
    previous=json.loads(original_raw);current=json.loads(approved_raw);expected=deepcopy(previous)
    datasets=[item for item in expected['datasets'] if item['dataset_id']=='binance_daily_matrix']
    require(len(datasets)==1,'F_C11_ONE_BINANCE_DAILY_DESCRIPTOR')
    datasets[0]['audit_sha256']=AUDIT;expected['updated_at']='2026-11-16T01:12:41+00:00'
    require(expected==current,'F_C11_ONLY_APPROVED_TWO_FIELD_TRANSITION')
    return approved_raw


def approval(direction_approval_sha256):
    raw=a.read(a.REPO/DOCUMENT)
    require(subprocess.check_output(['git','show','HEAD:'+DOCUMENT],cwd=a.REPO,timeout=20)==raw,
        'F_C11_SEPARATELY_COMMITTED_OWNER_AMENDMENT')
    receipt_raw=a.read(a.RUN/RECEIPT);receipt=json.loads(receipt_raw)
    require(receipt.get('status')=='OWNER_APPROVED_EXACT_C11_PREIMAGE_NO_QUOTA_RENEWAL'
        and receipt.get('document_sha256')==hashlib.sha256(raw).hexdigest()
        and receipt.get('direction_a_approval_sha256')==direction_approval_sha256
        and receipt.get('original_baseline_sha256')==f.BASELINE
        and receipt.get('approved_baseline_sha256')==PIN
        and receipt.get('f_policy_sha256')==f.policy_sha() and receipt.get('deadline_epoch')==f.DEADLINE
        and receipt.get('old_budgets_reset') is False and type(receipt.get('new_a1_starts')) is int
        and receipt['new_a1_starts']==0
        and type(receipt.get('approved_record_epoch')) in (int,float)
        and math.isfinite(receipt['approved_record_epoch'])
        and f.ACTIVATED<=receipt['approved_record_epoch']<=time.time()<f.DEADLINE,
        'F_C11_EXPLICIT_EXACT_APPROVAL_NOT_POLICY_OR_CLOCK_RESET')
    return hashlib.sha256(receipt_raw).hexdigest()


def saved():
    return transition(a.read(a.RUN/'baseline-manifest.json'),a.read(a.RUN/SAVED))
