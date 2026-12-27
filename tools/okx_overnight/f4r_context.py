"""Explicit, fixed generation selection; no latest discovery or file writes.

Legacy defaults remain available for immutable predecessor fixtures. A new
host invocation must name F4-R explicitly before importing its frozen source.
Every operational caller still authenticates the original authority/ledgers.
"""
import os
from pathlib import Path

KEY = 'PRIMUS_HMD_F4_CONTEXT'
NAME = 'F4R_20261119_STAGE2'
RM_NAME = 'F4RM_20261119_STAGE2'
FINISH_NAME = 'F4FINISH_20261119_STAGE2'
FINISH_CORRECTED_NAME = 'F4FINISH_20261119_STAGE2_CORRECTED'
COMPLETE_NAME = 'F4COMPLETE_20261119_STAGE2'
COMPLETE_CORRECTED_NAME = 'F4COMPLETE_20261119_STAGE2_CORRECTED'
COMPLETE_M_NAME = 'F4COMPLETE_20261119_STAGE2_MEASUREMENT_CORRECTED'
COMPLETE_M2_NAME = 'F4COMPLETE_20261119_STAGE2_ARITHMETIC_CORRECTED'
COMPLETE_M3_NAME = 'F4COMPLETE_20261119_STAGE2_MANAGER_CORRECTED'
COMPLETE_M4_NAME = 'F4COMPLETE_20261119_STAGE3_BRIDGE'
COMPLETE_M4_CORRECTED_NAME = 'F4COMPLETE_20261119_STAGE3_BRIDGE_CORRECTED'
M4_CONTEXTS=(COMPLETE_M4_NAME,COMPLETE_M4_CORRECTED_NAME)
COMPLETE_M5_NAME='F4M5_20261119_STAGE4_PRECREATE'
COMPLETE_M5_CORRECTED_NAME='F4M5_20261119_STAGE4_PRECREATE_CORRECTED'
M5_CONTEXTS=(COMPLETE_M5_NAME,COMPLETE_M5_CORRECTED_NAME)
NOW_NAME='F4NOW_20261119_STAGE5'
NOW_CORRECTED_NAME='F4NOW_20261119_STAGE5_CORRECTED'
JOURNAL_NAME='F4JOURNAL_20261119_STAGE6'
JOURNAL_CORRECTED_NAME='F4JOURNAL_20261119_STAGE6_CORRECTED'
JOURNAL_CONTEXTS=(JOURNAL_NAME,JOURNAL_CORRECTED_NAME)
FULL_UNIVERSE_NAME='F4FULL_20261120_STAGE7'
FULL_UNIVERSE_CORRECTED_NAME='F4FULL_20261120_STAGE7_CORRECTED'
RECEIPT_NAME='F4FULL_RECEIPT_20261120_STAGE7'
PIN_NAME='F4FULL_PIN_20261120_STAGE7'
PIN_CORRECTED_NAME='F4FULL_PIN_20261120_STAGE7_CORRECTED'
PIN_CONTEXTS=(PIN_NAME,PIN_CORRECTED_NAME)
GAP_NAME='F4_SOURCE_GAP_20261121_STAGE8'
GAP_CORRECTED_NAME='F4_SOURCE_GAP_20261121_STAGE8_CORRECTED'
GAP_PIN_NAME='F4_SOURCE_GAP_20261121_STAGE8_PIN_GUARDED'
GAP_ARGV_NAME='F4_SOURCE_GAP_20261121_STAGE8_ARGV_RECOVERY'
FIT_NAME='F4_FIT_ACCOUNTING_FINAL_20261121_STAGE8'
GUARD_NAME='F4_GUARD_PATH_OFFLINE_20261121'
GUARD_CORRECTED_NAME='F4_GUARD_PATH_OFFLINE_20261121_CORRECTED'
ACK_NAME='F4_ACK_SNAPSHOT_OFFLINE_20261121'
NAME_NAME='F4_MATCHING_NAME_OFFLINE_20261121'
SQLITE_NAME='F4_SQLITE_GUARD_OFFLINE_20261121'
VERIFIED_NAME='F4_SQLITE_VERIFIED_MATCHING_OFFLINE_20261121'
VERIFIED_V2_NAME='F4_SQLITE_VERIFIED_MATCHING_OFFLINE_20261121_V2'
COST_NAME='F4_GUARD_COST_COMPLETION_OFFLINE_20261122'
UNION_NAME='F4_WHOLE_UNION_QUALIFICATION_OFFLINE_20261122'
UNION_CORRECTED_NAME='F4_WHOLE_UNION_QUALIFICATION_OFFLINE_20261122_CORRECTED'
UNION_CONTEXTS=(UNION_NAME,UNION_CORRECTED_NAME)
COMMISSION_NAME='F4_COMMISSIONING_COMPLETION_20261122_STAGE9'
COMMISSION_CORRECTED_NAME=COMMISSION_NAME+'_CORRECTED'
COMMISSION_REQUAL_NAME=COMMISSION_NAME+'_REQUALIFIED'
PINJOIN_NAME='F4_PIN_JOIN_COMPLETION_20261122_STAGE9'
CLOCK_NAME='F4_STAGE9_CLOCK_COMPLETION_20261122'
CLOCK_CORRECTED_NAME=CLOCK_NAME+'_CORRECTED'
RESCHEDULE_NAME='F4_STAGE9_RESCHEDULE23_20261123'
RESCHEDULE_CORRECTED_NAME=RESCHEDULE_NAME+'_CORRECTED'
HOLD_JOIN_NAME='F4_STAGE9_HOLD_JOIN_20261123'
CLOSEOUT_NAME='F4_PREP_ACCOUNTING_CLOSEOUT_20261123'
CACHED_NAME='F4_CACHED_WITNESS_QUALIFICATION_20261123'
PRODUCER_NAME='F4_PRODUCER_CONTRACT_RECOVERY_20261123'
REWINDOW_NAME='F4_REWINDOW_COMPLETE_20261124'
REWINDOW_CORRECTED_NAME=REWINDOW_NAME+'_CORRECTIVE'
BOOTSTRAP_NIGHT_NAME='F4_BOOTSTRAP_NIGHT_20261124'
WINDOW_NAME='F4_CALENDAR_WINDOW_COMPLETE_20261124'
WINDOW_CORRECTED_NAME=WINDOW_NAME+'_CORRECTED'
WINDOW_CONTEXTS=(WINDOW_NAME,WINDOW_CORRECTED_NAME)
SINGLE_NAME='F4_SINGLE_SUCCESSOR_COMPLETION_20261124'
SINGLE_CORRECTED_NAME=SINGLE_NAME+'_CORRECTED'
BINDING_NAME='F4_PRE_NATIVE_BINDING_REPAIR_20261124'
REPLACEMENT_NAME='F4_REPLACEMENT_WINDOW_METADATA_20261125'
UTC_NAME='F4_UTC_TRANSACTION_COMPLETE_20261125'
CACHE_NAME='F4_UTC_CACHE_REQUALIFICATION_20261125'
PREFREEZE_NAME='F4_UTC_CACHE_PREFREEZE_20261125'
DATED_NAME='F4_DATED_DAY_SOURCE_COMPLETION_20261126'
DATED_RECOVERY_NAME='F4_DATED_QUALIFICATION_RECOVERY_20261126'
FASTPATH_NAME='F4_WITNESS_FASTPATH_COMPLETE_20261126'
MIRROR_NAME='F4_SHARED_MIRROR_SOURCE_REPAIR_20261126'
CPU_NAME='F4_CPU_CONTRACT_COMPLETION_20261126'
CPU_CLOCK_NAME='F4_CPU_CLOCK_CONTINUATION_20261127'
CPU_CLOCK_REPAIR_NAME='F4_CPU_CLOCK_TECHNICAL_CORRECTION_20261127'
BINDING_CONTINUATION_NAME='F4_BINDING_CLOCK_DAY_READ_CONTINUATION_20261127'
EXACT_NAME='F4_SQLITE_EXACT_SUCCESSOR_20261127'
DISK_NAME='F4_DISK_STOP_READMISSION_20261127'
METADATA_NAME='F4_METADATA_PROOF_QUALIFICATION_20261127'
METADATA_CORRECTED_NAME=METADATA_NAME+'_CORRECTED'
METADATA_CONTEXTS=(METADATA_NAME,METADATA_CORRECTED_NAME)
CLOSEOUT_28_NAME='F4_CLOSEOUT_20261128'
REENTRY_NAME='F4_FAST_REENTRY_20261201'
CLOSEOUT_LINEAGE=(CLOSEOUT_28_NAME,REENTRY_NAME)
METADATA_LINEAGE=(*METADATA_CONTEXTS,*CLOSEOUT_LINEAGE)
DISK_CONTEXTS=(DISK_NAME,*METADATA_LINEAGE)
EXACT_CONTEXTS=(EXACT_NAME,*DISK_CONTEXTS)
BINDING_CONTEXTS=(BINDING_CONTINUATION_NAME,*EXACT_CONTEXTS)
CPU_REPAIR_CONTEXTS=(CPU_CLOCK_REPAIR_NAME,*BINDING_CONTEXTS)
CPU_CLOCK_CONTEXTS=(CPU_CLOCK_NAME,*CPU_REPAIR_CONTEXTS)
CPU_CONTEXTS=(CPU_NAME,*CPU_CLOCK_CONTEXTS)
FASTPATH_CONTEXTS=(FASTPATH_NAME,MIRROR_NAME,*CPU_CONTEXTS)
DATED_CONTEXTS=(DATED_NAME,DATED_RECOVERY_NAME,*FASTPATH_CONTEXTS)
CACHE_CONTEXTS=(CACHE_NAME,PREFREEZE_NAME,*DATED_CONTEXTS)
UTC_CONTEXTS=(UTC_NAME,*CACHE_CONTEXTS)
SINGLE_CONTEXTS=(SINGLE_NAME,SINGLE_CORRECTED_NAME,BINDING_NAME,REPLACEMENT_NAME,*UTC_CONTEXTS)
REWINDOW_CONTEXTS=(REWINDOW_NAME,REWINDOW_CORRECTED_NAME,BOOTSTRAP_NIGHT_NAME,*WINDOW_CONTEXTS,*SINGLE_CONTEXTS)
CLOSEOUT_CONTEXTS=(CLOSEOUT_NAME,CACHED_NAME,PRODUCER_NAME,*REWINDOW_CONTEXTS)
RESCHEDULE_CONTEXTS=(RESCHEDULE_NAME,RESCHEDULE_CORRECTED_NAME,HOLD_JOIN_NAME,*CLOSEOUT_CONTEXTS)
CLOCK_INITIAL_CONTEXTS=(CLOCK_NAME,RESCHEDULE_NAME)
CLOCK_CORRECTED_CONTEXTS=(CLOCK_CORRECTED_NAME,RESCHEDULE_CORRECTED_NAME,HOLD_JOIN_NAME,*CLOSEOUT_CONTEXTS)
CLOCK_CONTEXTS=(*CLOCK_INITIAL_CONTEXTS,*CLOCK_CORRECTED_CONTEXTS)
SUCCESSOR_CONTEXTS=(PINJOIN_NAME,*CLOCK_CONTEXTS)
COMMISSION_CONTEXTS=(COMMISSION_NAME,COMMISSION_CORRECTED_NAME,COMMISSION_REQUAL_NAME,*SUCCESSOR_CONTEXTS)
QUALIFIED_OLD_CONTEXTS=(*UNION_CONTEXTS,*COMMISSION_CONTEXTS)
OFFLINE_CONTEXTS=(GUARD_NAME,GUARD_CORRECTED_NAME,ACK_NAME,NAME_NAME,SQLITE_NAME,VERIFIED_NAME,VERIFIED_V2_NAME,COST_NAME,*UNION_CONTEXTS)
QUALIFICATION_CONTEXTS=(*OFFLINE_CONTEXTS,*COMMISSION_CONTEXTS)
GAP_CONTEXTS=(GAP_NAME,GAP_CORRECTED_NAME,GAP_PIN_NAME,GAP_ARGV_NAME,FIT_NAME,*COMMISSION_CONTEXTS)
UNIVERSE_CONTEXTS=(FULL_UNIVERSE_NAME,FULL_UNIVERSE_CORRECTED_NAME,RECEIPT_NAME,*PIN_CONTEXTS,*GAP_CONTEXTS)
NOW_CONTEXTS=(NOW_NAME,NOW_CORRECTED_NAME,*JOURNAL_CONTEXTS,*UNIVERSE_CONTEXTS)
SPLIT_CONTEXTS=(*M4_CONTEXTS,*M5_CONTEXTS,*NOW_CONTEXTS)
COMPLETE_CONTEXTS=(COMPLETE_NAME,COMPLETE_CORRECTED_NAME,COMPLETE_M_NAME,COMPLETE_M2_NAME,COMPLETE_M3_NAME,*SPLIT_CONTEXTS)
FULL_CONTEXTS=(FINISH_NAME,FINISH_CORRECTED_NAME,*COMPLETE_CONTEXTS)
CONTROL = Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1')


def selected(value=None):
    value = os.environ.get(KEY, '') if value is None else value
    if value not in ('', NAME, RM_NAME,*FULL_CONTEXTS,*OFFLINE_CONTEXTS):raise ValueError('F4_EXPLICIT_KNOWN_CONTEXT_ONLY')
    return value != ''


def authority_module(name):
    if name==REENTRY_NAME:
        from tools.okx_overnight import f4reentry as authority
        return authority
    if name==CLOSEOUT_28_NAME:
        from tools.okx_overnight import f4closeout28 as authority
        return authority
    if name in METADATA_CONTEXTS:
        from tools.okx_overnight import f4metadata as authority
        return authority
    if name==DISK_NAME:
        from tools.okx_overnight import f4disk as authority
        return authority
    if name==EXACT_NAME:
        from tools.okx_overnight import f4exact as authority
        return authority
    if name==BINDING_CONTINUATION_NAME:
        from tools.okx_overnight import f4binding_continuation as authority
        return authority
    if name==CPU_CLOCK_REPAIR_NAME:
        from tools.okx_overnight import f4cpuclock_repair as authority
        return authority
    if name==CPU_CLOCK_NAME:
        from tools.okx_overnight import f4cpuclock as authority
        return authority
    if name in CPU_CONTEXTS:
        from tools.okx_overnight import f4cpu as authority
        return authority
    if name==MIRROR_NAME:
        from tools.okx_overnight import f4mirror as authority
        return authority
    if name==FASTPATH_NAME:
        from tools.okx_overnight import f4fastpath as authority
        return authority
    if name==DATED_RECOVERY_NAME:
        from tools.okx_overnight import f4dated_recovery as authority
    elif name==DATED_NAME:
        from tools.okx_overnight import f4dated_authority as authority
    elif name==PREFREEZE_NAME:
        from tools.okx_overnight import f4cache_prefreeze as authority
    elif name==CACHE_NAME:
        from tools.okx_overnight import f4cache_authority as authority
    elif name==UTC_NAME:
        from tools.okx_overnight import f4utc_authority as authority
    elif name==REPLACEMENT_NAME:
        from tools.okx_overnight import f4replacement as authority
    elif name==BINDING_NAME:
        from tools.okx_overnight import f4binding_repair as authority
    elif name in SINGLE_CONTEXTS:
        from tools.okx_overnight import f4single_successor as authority
    elif name in WINDOW_CONTEXTS:
        from tools.okx_overnight import f4calendar_window as authority
    elif name==BOOTSTRAP_NIGHT_NAME:
        from tools.okx_overnight import f4bootstrap_night as authority
    elif name in REWINDOW_CONTEXTS:
        from tools.okx_overnight import f4rewindow as authority
    elif name==PRODUCER_NAME:
        from tools.okx_overnight import f4producer_contract as authority
    elif name in CLOSEOUT_CONTEXTS:
        from tools.okx_overnight import f4prep_closeout as authority
    elif name in RESCHEDULE_CONTEXTS:
        from tools.okx_overnight import f4reschedule_authority as authority
    elif name in CLOCK_CONTEXTS:
        from tools.okx_overnight import f4clock_authority as authority
    elif name==PINJOIN_NAME:
        from tools.okx_overnight import f4pinjoin_authority as authority
    elif name in COMMISSION_CONTEXTS:
        from tools.okx_overnight import f4commission_authority as authority
    elif name in UNION_CONTEXTS:
        from tools.okx_overnight import f4union_authority as authority
    elif name==COST_NAME:
        from tools.okx_overnight import f4guard_cost_authority as authority
    elif name==VERIFIED_V2_NAME:
        from tools.okx_overnight import f4verified_v2_authority as authority
    elif name==VERIFIED_NAME:
        from tools.okx_overnight import f4verified_authority as authority
    elif name==SQLITE_NAME:
        from tools.okx_overnight import f4sqlite_authority as authority
    elif name==NAME_NAME:
        from tools.okx_overnight import f4name_authority as authority
    elif name==ACK_NAME:
        from tools.okx_overnight import f4ack_authority as authority
    elif name in OFFLINE_CONTEXTS:
        from tools.okx_overnight import f4guard_authority as authority
    elif name==FIT_NAME:
        from tools.okx_overnight import f4fit_authority as authority
    elif name in GAP_CONTEXTS:
        from tools.okx_overnight import f4gap_authority as authority
    elif name in PIN_CONTEXTS:
        from tools.okx_overnight import f4pin_authority as authority
    elif name==RECEIPT_NAME:
        from tools.okx_overnight import f4receipt_authority as authority
    elif name in UNIVERSE_CONTEXTS:
        from tools.okx_overnight import f4full_authority as authority
    elif name in JOURNAL_CONTEXTS:
        from tools.okx_overnight import f4journal_authority as authority
    elif name in NOW_CONTEXTS:
        from tools.okx_overnight import f4now_authority as authority
    elif name in M5_CONTEXTS:
        from tools.okx_overnight import f4complete_m5_authority as authority
    elif name in M4_CONTEXTS:
        from tools.okx_overnight import f4complete_m4_authority as authority
    elif name==COMPLETE_M3_NAME:
        from tools.okx_overnight import f4complete_m3_authority as authority
    elif name==COMPLETE_M2_NAME:
        from tools.okx_overnight import f4complete_m2_authority as authority
    elif name==COMPLETE_M_NAME:
        from tools.okx_overnight import f4complete_m_authority as authority
    elif name in COMPLETE_CONTEXTS:
        from tools.okx_overnight import f4complete_authority as authority
    elif name in (FINISH_NAME,FINISH_CORRECTED_NAME):
        from tools.okx_overnight import f4finish_authority as authority
    elif name==RM_NAME:
        from tools.okx_overnight import f4rm_authority as authority
    elif name==NAME:
        from tools.okx_overnight import f4r_authority as authority
    else:raise ValueError('F4_EXACT_CONTEXT_AUTHORITY')
    return authority


def context():
    if not selected():return None
    if os.environ.get(KEY) in COMMISSION_CONTEXTS:
        name=os.environ[KEY];authority=authority_module(name)
        from tools.okx_overnight import f4commission_requal
        stage_name='f4-stage-10' if name in DATED_CONTEXTS else 'f4-stage-9'
        root=CONTROL/authority.ROOT_NAME
        if name in METADATA_CONTEXTS:root/= 'primary' if name==METADATA_NAME else 'correction'
        return dict(name=name,root=root,stage=CONTROL/stage_name,
            stage_name=stage_name,first=authority.FIRST,deadline=authority.DEADLINE,
            prep_end=(f4commission_requal.PREP_END if name==COMMISSION_REQUAL_NAME else authority.PREP_END),
            token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,
            manifest=authority.MANIFEST,origin=CONTROL/('f4-shared/canonical-origin-stage10.json'
                if name in DATED_CONTEXTS else 'f4-shared/canonical-origin-stage9.json'),
            native_pair=(('native-140-2g','native-141-1g') if name==METADATA_NAME else
                ('native-142-2g','native-143-1g') if name==METADATA_CORRECTED_NAME else
                ('native-146-2g','native-147-1g') if name==REENTRY_NAME else
                ('native-144-2g','native-145-1g') if name==CLOSEOUT_28_NAME else
                ('native-138-2g','native-139-1g') if name==DISK_NAME else
                ('native-136-2g','native-137-1g') if name==EXACT_NAME else
                ('native-134-2g','native-135-1g') if name in CPU_REPAIR_CONTEXTS else
                ('native-132-2g','native-133-1g') if name in CPU_CONTEXTS else
                ('native-130-2g','native-131-1g') if name==MIRROR_NAME else
                ('native-128-2g','native-129-1g') if name==FASTPATH_NAME else
                ('native-126-2g','native-127-1g') if name==DATED_RECOVERY_NAME else
                ('native-124-2g','native-125-1g') if name==DATED_NAME else
                ('native-122-2g','native-123-1g') if name in CACHE_CONTEXTS else
                ('native-120-2g','native-121-1g') if name==UTC_NAME else
                ('native-118-2g','native-119-1g') if name==REPLACEMENT_NAME else
                ('native-116-2g','native-117-1g') if name==BINDING_NAME else
                ('native-112-2g','native-113-1g') if name==SINGLE_NAME else
                ('native-114-2g','native-115-1g') if name==SINGLE_CORRECTED_NAME else
                ('native-108-2g','native-109-1g') if name==WINDOW_NAME else
                ('native-110-2g','native-111-1g') if name==WINDOW_CORRECTED_NAME else
                ('native-104-2g','native-105-1g') if name==REWINDOW_NAME else
                ('native-106-2g','native-107-1g') if name in (REWINDOW_CORRECTED_NAME,BOOTSTRAP_NIGHT_NAME) else
                ('native-102-2g','native-103-1g') if name==PRODUCER_NAME else
                ('native-100-2g','native-101-1g') if name==CACHED_NAME else
                ('native-98-2g','native-99-1g') if name==CLOSEOUT_NAME else
                ('native-96-2g','native-97-1g') if name==HOLD_JOIN_NAME else
                ('native-92-2g','native-93-1g') if name in CLOCK_INITIAL_CONTEXTS else
                ('native-94-2g','native-95-1g') if name in CLOCK_CORRECTED_CONTEXTS else
                ('native-90-2g','native-91-1g') if name==PINJOIN_NAME else
                ('native-88-2g','native-89-1g') if name==COMMISSION_REQUAL_NAME else
                ('native-86-2g','native-87-1g') if name==COMMISSION_CORRECTED_NAME
                else ('native-84-2g','native-85-1g')))
    if os.environ.get(KEY) in OFFLINE_CONTEXTS:
        name=os.environ[KEY];authority=authority_module(name);root=CONTROL/authority.ROOT_NAME
        return dict(name=name,root=root,stage=root/'NO-MARKET',stage_name='NO-MARKET',
            first=authority.FIRST,deadline=authority.DEADLINE,prep_end=authority.PREP_END,
            token=authority.TOKEN,worker_token=None,manifest=authority.MANIFEST,
            origin=root/'NO-MARKET-ORIGIN.json',
            native_pair=(('native-82-2g','native-83-1g') if name==UNION_CORRECTED_NAME else
                ('native-80-2g','native-81-1g') if name==UNION_NAME else
                ('native-78-2g','native-79-1g') if name==COST_NAME else
                ('native-76-2g','native-77-1g') if name==VERIFIED_V2_NAME else
                ('native-74-2g','native-75-1g') if name==VERIFIED_NAME else
                ('native-72-2g','native-73-1g') if name==SQLITE_NAME else
                ('native-70-2g','native-71-1g') if name==NAME_NAME else
                ('native-68-2g','native-69-1g') if name==ACK_NAME else
                ('native-64-2g','native-65-1g') if name==GUARD_NAME
                else ('native-66-2g','native-67-1g')))
    if os.environ.get(KEY) in GAP_CONTEXTS:
        name=os.environ[KEY];authority=authority_module(name)
        return dict(name=name,root=CONTROL/authority.ROOT_NAME,stage=CONTROL/'f4-stage-8',
            stage_name='f4-stage-8',first=authority.FIRST,deadline=authority.DEADLINE,
            prep_end=authority.PREP_END,token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,
            manifest=authority.MANIFEST,origin=CONTROL/'f4-shared/canonical-origin-stage8.json',
            native_pair=(('native-54-2g','native-55-1g') if name==GAP_NAME else
                ('native-56-2g','native-57-1g') if name==GAP_CORRECTED_NAME else
                ('native-58-2g','native-59-1g') if name==GAP_PIN_NAME else
                ('native-62-2g','native-63-1g') if name==FIT_NAME else
                ('native-60-2g','native-61-1g')))
    if os.environ.get(KEY) in UNIVERSE_CONTEXTS:
        name=os.environ[KEY];authority=authority_module(name)
        return dict(name=name,root=CONTROL/('f4-pin-contract-final-20261120-v1' if name in PIN_CONTEXTS else 'f4-full-universe-receipt-20261120-v1' if name==RECEIPT_NAME
                else 'f4-full-universe-recovery-20261120-v1'),stage=CONTROL/'f4-stage-7',
            stage_name='f4-stage-7',first=authority.FIRST,deadline=authority.DEADLINE,
            prep_end=authority.PREP_END,token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,
            manifest=authority.MANIFEST,origin=CONTROL/'f4-shared/canonical-origin-stage7.json',
            native_pair=(('native-50-2g','native-51-1g') if name==PIN_NAME else
                ('native-52-2g','native-53-1g') if name==PIN_CORRECTED_NAME else
                ('native-48-2g','native-49-1g') if name==RECEIPT_NAME else
                ('native-46-2g','native-47-1g') if name==FULL_UNIVERSE_CORRECTED_NAME
                else ('native-44-2g','native-45-1g')))
    if os.environ.get(KEY) in JOURNAL_CONTEXTS:
        name=os.environ[KEY];authority=authority_module(name)
        return dict(name=name,root=CONTROL/'f4-journal-recovery-20261119-v1',stage=CONTROL/'f4-stage-6',
            stage_name='f4-stage-6',first=authority.FIRST,deadline=authority.DEADLINE,
            prep_end=authority.PREP_END,token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,
            manifest=authority.MANIFEST,origin=CONTROL/'f4-shared/canonical-origin-stage6.json',
            native_pair=(('native-42-2g','native-43-1g') if name==JOURNAL_CORRECTED_NAME
                else ('native-40-2g','native-41-1g')))
    if os.environ.get(KEY) in NOW_CONTEXTS:
        name=os.environ[KEY];authority=authority_module(name)
        return dict(name=name,root=CONTROL/'f4-finish-now-20261119-v1',stage=CONTROL/'f4-stage-5',
            stage_name='f4-stage-5',first=authority.FIRST,deadline=authority.DEADLINE,
            prep_end=authority.PREP_END,token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,
            manifest=authority.MANIFEST,origin=CONTROL/'f4-shared/canonical-origin-stage5.json',
            native_pair=(('native-38-2g','native-39-1g') if name==NOW_CORRECTED_NAME
                else ('native-36-2g','native-37-1g')))
    if os.environ.get(KEY) in M5_CONTEXTS:
        name=os.environ[KEY];authority=authority_module(name)
        return dict(name=name,root=CONTROL/'f4complete-m5-20261119-v1',stage=CONTROL/'f4-stage-4',
            stage_name='f4-stage-4',first=authority.FIRST,deadline=authority.DEADLINE,
            prep_end=authority.PREP_END,token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,
            manifest=authority.MANIFEST,origin=CONTROL/'f4-shared/canonical-origin-stage4.json',
            native_pair=(('native-34-2g','native-35-1g') if name==COMPLETE_M5_CORRECTED_NAME
                else ('native-32-2g','native-33-1g')))
    if os.environ.get(KEY) in M4_CONTEXTS:
        name=os.environ[KEY];authority=authority_module(name)
        return dict(name=name,root=CONTROL/'f4complete-m4-20261119-v1',stage=CONTROL/'f4-stage-3',
            stage_name='f4-stage-3',first=authority.FIRST,deadline=authority.DEADLINE,
            prep_end=authority.PREP_END,token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,
            manifest=authority.MANIFEST,origin=CONTROL/'f4-shared/canonical-origin-stage3.json',
            native_pair=(('native-30-2g','native-31-1g') if name==COMPLETE_M4_CORRECTED_NAME
                else ('native-28-2g','native-29-1g')))
    if os.environ.get(KEY) in COMPLETE_CONTEXTS:
        name=os.environ[KEY];authority=authority_module(name)
        return dict(name=name,root=CONTROL/'f4complete-20261119-v1',stage=CONTROL/'f4-stage-2',
            stage_name='f4-stage-2',first=authority.FIRST,deadline=authority.DEADLINE,
            prep_end=authority.PREP_END,token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,
            manifest=authority.MANIFEST,origin=CONTROL/'f4-shared/canonical-origin-stage2.json',
            native_pair=(('native-26-2g','native-27-1g') if name==COMPLETE_M3_NAME else
                ('native-24-2g','native-25-1g') if name==COMPLETE_M2_NAME else
                ('native-22-2g','native-23-1g') if name==COMPLETE_M_NAME else
                ('native-20-2g','native-21-1g') if name==COMPLETE_CORRECTED_NAME
                else ('native-18-2g','native-19-1g')))
    if os.environ.get(KEY) in (FINISH_NAME,FINISH_CORRECTED_NAME):
        name=os.environ[KEY];authority=authority_module(name)
        return dict(name=name,root=CONTROL/'f4finish-20261119-v1',stage=CONTROL/'f4-stage-2',
            stage_name='f4-stage-2',first=authority.FIRST,deadline=authority.DEADLINE,
            token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,manifest=authority.MANIFEST,
            origin=CONTROL/'f4-shared/canonical-origin-stage2.json',
            native_pair=(('native-16-2g','native-17-1g') if name==FINISH_CORRECTED_NAME
                else ('native-14-2g','native-15-1g')))
    if os.environ.get(KEY)==RM_NAME:
        from tools.okx_overnight import f4rm_authority as authority
        return dict(name=RM_NAME,root=CONTROL/'f4rm-20261119-v1',stage=CONTROL/'f4-stage-2',
            stage_name='f4-stage-2',first=authority.FIRST,deadline=authority.DEADLINE,
            token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,manifest=authority.MANIFEST,
            origin=CONTROL/'f4-shared/canonical-origin-stage2.json',
            native_pair=('native-12-2g','native-13-1g'))
    from tools.okx_overnight import f4r_authority as authority
    return dict(name=NAME, root=CONTROL/'f4r-20261119-v1', stage=CONTROL/'f4-stage-2',
        stage_name='f4-stage-2', first=authority.FIRST, deadline=authority.DEADLINE,
        token=authority.TOKEN, worker_token=authority.WORKER_TOKEN, manifest=authority.MANIFEST,
        origin=CONTROL/'f4-shared/canonical-origin-stage2.json',
        #8 failed its full suite;9 is deliberately unused. This is the ONE
        # explicitly approved corrective pair, not newest-green discovery.
        native_pair=('native-10-2g', 'native-11-1g'))


def prefix():
    return f'import os;os.environ[{KEY!r}]={os.environ[KEY]!r};' if selected() else ''

def stage_pattern():
    if os.environ.get(KEY) in DATED_CONTEXTS:return 'f4-stage-(?:[1-9]|10)'
    if os.environ.get(KEY) in COMMISSION_CONTEXTS:return 'f4-stage-[1-9]'
    if os.environ.get(KEY) in GAP_CONTEXTS:return 'f4-stage-[1-8]'
    if os.environ.get(KEY) in UNIVERSE_CONTEXTS:return 'f4-stage-[1-7]'
    if os.environ.get(KEY) in JOURNAL_CONTEXTS:return 'f4-stage-[1-6]'
    return 'f4-stage-[1-5]' if os.environ.get(KEY) in NOW_CONTEXTS else 'f4-stage-[1-4]'


def finite_clock_limit():
    """Pure content bound, NOT ledger authority or permission to start IO.

    The stage9 card already has a different, fixed hard end. Actual callers
    still authenticate its immutable authority and SAME pending worker lease.
    Never mutate the retained finite budget's global policy/default deadline.
    """
    name=os.environ.get(KEY)
    if name in COMMISSION_CONTEXTS:return authority_module(name).DEADLINE
    from tools.okx_overnight.f_finish_budget import DEADLINE
    return DEADLINE


def live_stage_names():
    """Content-only path gate; the actual host still authenticates both DBs."""
    return tuple('f4-stage-'+str(n) for n in range(1,
        11 if os.environ.get(KEY) in DATED_CONTEXTS else 10 if os.environ.get(KEY) in COMMISSION_CONTEXTS else 4))

def expanded_cap(name=None):
    return (6 if (os.environ.get(KEY) if name is None else name) in (*NOW_CONTEXTS,*OFFLINE_CONTEXTS) else 4)*1024**2

def allocation_stages():
    return tuple('f4-stage-'+str(n) for n in range(1,
        11 if os.environ.get(KEY) in DATED_CONTEXTS else 10 if os.environ.get(KEY) in COMMISSION_CONTEXTS else
        9 if os.environ.get(KEY) in (*GAP_CONTEXTS,*OFFLINE_CONTEXTS) else 8 if os.environ.get(KEY) in UNIVERSE_CONTEXTS else
        7 if os.environ.get(KEY) in JOURNAL_CONTEXTS else 6))
