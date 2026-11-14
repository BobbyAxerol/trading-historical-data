"""Explicit owner-approved offline full A1 context; no side effects on import.

Keeps original N2/R1/R2 clocks, starts and immutable receipts unchanged.
Only the new named controller can register its one fixture and one full worker.
"""
from copy import deepcopy
import hashlib
import json
import math
from pathlib import Path

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import authority as old, night_n2 as n, packet_c as c

MIB,GIB=1024**2,1024**3
PACKET_ID='A1-FULL-20261114'
STARTED,DEADLINE=1794634240,1794763840  #12:30:40VN14Nov ->00:30:40VN16Nov.
OWNER_REPLY='Thế duyệt nhé, bạn làm nhanh đi, có cái đấy thôi mà làm mãi k xong nữa'
APPROVAL_ENV='PRIMUS_HMD_OKX_A1_FULL_20261114_APPROVED'
PROPOSAL='OKX_A1_FULL_EXECUTION_PACKET_20261114.md'
PROPOSAL_COMMIT='f8e2b75'
PROPOSAL_SHA='78133d55ac6c273be6fb003aafb335d88fae5b1201cb419897cde4f3459c3cfd'
RUN=(n.RUNTIME/'state/okx_historical/phase_h06_acceptance/20261114-A1-full-v1').resolve()
BULK=RUN/'bulk'
R2=(n.RUNTIME/'state/okx_historical/phase_n2_recovery/20261114-R2-v1').resolve()
R1=(n.RUNTIME/'state/okx_historical/phase_n2_recovery/20261114-R1-v1').resolve()
OLD_A1=(n.RUN/'a1').resolve()
OLD_CLOSEOUT=n.RUN/'c-successor-v3'
MANIFEST='dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8'
A1_CAPS=dict(old.CAPS['N02'],wall_seconds=36*3600,cpu_seconds=110000,temp_bytes=128*GIB)
PREP_CPU,PREP_READ=300,64*MIB
CONTROLLER_CPU,CONTROLLER_READ,CONTROLLER_OUTPUT=600,512*MIB,8*MIB
PRIOR_CPU,PRIOR_READ=2435.126392,19157712494
R2_RESULT_SHA='519dc021dee751a7a434b13a4916429508998b12cb80a1c3c70ddf9d0cabde19'
R2_FINAL_SHA='340871b7a2d46da300b9cf0ed92c9e01488bb69e40f5041710bf31bd5676eb40'
R2_SOURCE_SHA='2b80709e3b7b95c61613fba396e752aadcb39016f1ae968f0268f959b83e0075'
OLD_FAILURE_SHA='f589ef3c3275b9159fdf6b37775998a66636b7cb0bf817759745c0f13e2ad147'
R1_COMPLETION_SHA='687dc6f16c9c6bad43c8106b4f8b73286015a04d2c5cef48a3b4a55eba88ecec'
SEMANTIC_FILES=('tools/okx_overnight/a1_pipeline.py','tools/okx_overnight/a1_exact.py',
    'collectors/okx/nonbook_archive.py','collectors/okx/nonbook_input.py',
    'collectors/okx/history_storage.py','collectors/okx/core_history.py')
TESTS=['tests.test_okx_'+name for name in ('overnight_a1_exact','overnight_a1_pipeline',
    'overnight_a1_meter','overnight_a1_queries','overnight_a1_inventory',
    'overnight_a1_benchmark','overnight_n02_worker','overnight_n02_worker_codecs',
    'overnight_n02_readiness','nonbook_input','history_snapshot','n204_offline_profile',
    'n2_r2_measurement','a1_full')]
SOURCE_ROOT='tools/okx_overnight/a1_full_control.py'
CLOSEOUT_PINS={'f0-result.json':'dadc7dbcb3dea400e2f73d0fd51f618687414b4e464c3adcf63a377e10608e4b',
    'f0-observed.json':'0b588125ce3e19e589a0a5cfe7466d0ee9faca14feaa1d8a0a14daff56f54047'}


def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()


def validate_activation(doc,*,now):
    require(doc['packet']==PACKET_ID and doc['owner_reply']==OWNER_REPLY
        and doc['proposal_sha256']==PROPOSAL_SHA and doc['started_epoch']==STARTED
        and doc['deadline_epoch']==DEADLINE and doc['caps']==A1_CAPS
        and doc['manifest_sha256']==MANIFEST and doc['clock_domain']==n.BOOT
        and doc['prior_budgets_reset'] is False and doc['max_starts']==2
        and doc['network_requests']==doc['raw_deleted']==0 and doc['consumer_released'] is False
        and math.isfinite(now) and STARTED<=now<DEADLINE-60,'FULL_A1_EXACT_NEW_AUTHORITY')
    return DEADLINE


def a1_deadline(reg):return DEADLINE


def validate_registration(reg,phase,activation,ready,*,now):
    validate_activation(activation,now=now)
    require(reg['packet']==phase['packet']==PACKET_ID and reg['phase']=='N02'
        and reg['caps']==A1_CAPS and reg['attempt']=='a1' and reg['prior_attempts']==[]
        and reg['phase_started_epoch']==phase['phase_started_epoch']==STARTED
        and reg['deadline_epoch']==phase['deadline_epoch']==DEADLINE
        and reg['activation_sha256']==digest(activation)
        and reg['phase_activation_sha256']==digest(phase)
        and reg['readiness']==ready and phase['predecessor_readiness_sha256']==digest(ready)
        and reg['manifest_sha256']==MANIFEST and reg['clock_domain']==n.BOOT
        and PRIOR_CPU+PREP_CPU+CONTROLLER_CPU<=reg['cpu_seconds_debit']<109940
        and PRIOR_READ+PREP_READ+CONTROLLER_READ<=reg['read_bytes_debit']<256*GIB
        and reg['retained_temp_bytes_debit']>=0 and reg['metadata_output_bytes_debit']>=138317824
        and reg['regression']['passed'] is True and reg['regression']['skipped']==0,
        'FULL_A1_ONE_START_FIXED_CAPS_CLOCK_AND_CUMULATIVE_DEBITS')
    return DEADLINE


def verify_capture(root,run,reg):
    # Reuse F0's exact old failure/clean-closeout semantics, not a forged B2 exit0.
    for name,pin in reg['closeout_pins'].items():
        require(sha(Path(run)/name)==pin,'FULL_A1_RETAINED_F0_PIN')
    return c.verify_capture(root,run,reg)


def qualify_retained_measurement(bound,retained,old_inventory,*,semantic_pins,current_pins):
    require(retained['passed'] is True and retained['selection_parts']==16
        and retained['selection_rows']==28956 and len(retained['groups'])==8
        and bound['groups']==old_inventory['groups']
        and bound['measurement_parts']==old_inventory['measurement_parts']==16
        and bound['measurement_rows']==old_inventory['measurement_rows']==28956
        and [(x['relative'],x['report_sha256']) for x in bound['artifacts']]==
            [(x['relative'],x['report_sha256']) for x in old_inventory['artifacts']]
        and all(semantic_pins[k]==current_pins[k] for k in SEMANTIC_FILES),
        'FULL_A1_SAME_MEASURED_PIPELINE_AND_ALL248_INPUTS')
    fit=deepcopy(retained['fit'])
    require(fit['multiplier']==2 and fit['source_accepted'] is False
        and fit['read_model']=='WHOLE_SHARD_BYTES_PLUS_SCALED_PIPELINE_RESIDUAL_V2',
        'FULL_A1_RETAINED_REAL_MEASUREMENT_NOT_NEW_SAMPLE')
    return fit


def retained_fit(bound,reg,phase_dir):
    path=Path('/r2/measurement/result.json')
    require(sha(path)==R2_RESULT_SHA and sha('/r2/source.zip')==R2_SOURCE_SHA,
        'FULL_A1_IMMUTABLE_R2_MEASUREMENT')
    source=json.loads(Path('/r2/activation.json').read_bytes())['source_sha256']
    current={name:sha(Path('/tmp/source')/name) for name in SEMANTIC_FILES}
    fit=qualify_retained_measurement(bound,json.loads(path.read_bytes()),
        json.loads(Path('/retained-inventory.json').read_bytes()),semantic_pins=source,current_pins=current)
    # Rebase old planning conservatively on the newly reserved costs; never
    # subtract a recorded cost or refund the conservative failed R1 charge.
    fit['estimated_totals']['cpu_seconds']+=PREP_CPU+CONTROLLER_CPU+600
    fit['estimated_totals']['read_bytes']+=PREP_READ+CONTROLLER_READ+GIB
    fit['estimated_totals']['output_bytes']+=CONTROLLER_OUTPUT+64*MIB
    fit['estimated_totals']['temp_bytes']+=reg['retained_temp_bytes_debit']+GIB
    fit['blocking_resources']=[k for k,v in fit['estimated_totals'].items() if v>A1_CAPS[k]]
    fit['status']='STOP_A1_ESTIMATE_EXCEEDS_CAP' if fit['blocking_resources'] else 'FIT_FOR_FULL_A1_WITHIN_CAPS_NOT_ACCEPTANCE'
    fit.update(execution_approved=False,phase_caps_unchanged=False,new_explicit_packet=PACKET_ID,
        measurement_reused=True,measurement_sha256=R2_RESULT_SHA,no_new_measurement=True)
    return fit
