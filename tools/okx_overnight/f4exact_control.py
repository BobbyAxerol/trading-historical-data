"""Approved one-use exact-SQLite activation; RAM-first ledger qualification."""
import json
import os
import resource
import signal
import sqlite3
import time
from contextlib import closing
from tools.okx_overnight import f4exact as a,f4r_context as c,f_finish_budget as f,f4dated_control as old
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
if os.environ.get(c.KEY) in c.DISK_CONTEXTS:a=c.authority_module(os.environ[c.KEY])

MODULE='tools/okx_overnight/f4exact_control.py'
def now():return int(time.time()*1000)
def headrooms(db):
    from tools.okx_overnight import f4commission_control as ctl
    totals=f._totals(db);whole=ctl.whole(dict(charged=totals));stage=f._totals(db,'F4')
    for used,cap in ((totals,a.FINITE_CAPS),(whole,a.WHOLE_CAPS),
        (stage,dict(zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP)))):
        f.require(all(used[k]+a.PREP[k]<=v for k,v in cap.items()),'F4EXACT_ALL_OLD_PLUS_NEW_PREP_FIT')
    return dict(finite=totals,whole=whole,stage=stage)
def grant(db,shared,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    receipt=a.install(db,source_commit=source_commit,source_sha256=source_sha256,
        retained_sha256=retained_sha256,now_ms=now_ms)
    with f.transaction(shared):immutable_record(shared,a.TABLE,receipt['authority'])
    f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=source_sha256,
        budget=a.PREP,now_ms=now_ms,temp_peak_bytes=2*f.GIB)
    a.pending(db,now_ms=now_ms);return receipt
def clones():
    from tools.okx_overnight import f4commission_control as ctl,n04_budget as daily,f4r_stop
    with closing(sqlite3.connect(':memory:',isolation_level=None)) as db,closing(sqlite3.connect(':memory:',isolation_level=None)) as shared:
        for path,target in ((ctl.activation.RUN/'budget.sqlite',db),(ctl.SHARED/'ledger.sqlite',shared)):
            with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as original:
                original.execute('PRAGMA query_only=ON');original.backup(target)
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        mirror=shared.execute('SELECT * FROM reservations ORDER BY rowid').fetchall();stamp=now()
        before=headrooms(db)
        receipt=grant(db,shared,source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64,now_ms=stamp)
        state=f.status(db,binding=a.BINDING,now_ms=stamp);shared.row_factory=sqlite3.Row
        report=daily.status(shared,binding=f4r_stop.SHARED_BINDING,policy=f4r_stop.SHARED_POLICY,now_ms=stamp)
        expected_pending=len(a.original_holds())+1
        f.require(state['pending']==expected_pending and report['pending_reservations']==0 and report['stop_reason'] is None
            and a.worker_limit(db)['cpu_millis']==12000000,'F4EXACT_SEVEN_HOLDS_UNCHANGED_MARKET_AND_SPARSE_SHARED')
        f.require(rows==a.old_rows(db) and mirror==[tuple(v) for v in shared.execute('SELECT * FROM reservations ORDER BY rowid')],
            'F4EXACT_ORIGINAL_RESERVATIONS_UNCHANGED_IN_RAM')
        try:f.note_get(db,binding=a.BINDING,token=a.TOKEN,now_ms=stamp)
        except f.Refused:pass
        else:raise ValueError('F4EXACT_PREP_HAS_ZERO_TRANSPORT_AUTHORITY')
        # RAM-only hypothetical qualification: exercise every REAL independent
        # join, while explicitly not claiming native/matching/precreate PASS.
        from unittest.mock import patch
        from tools.okx_overnight import f4full_measure,f4_m5_precreate,f4_production18_control as native_control
        executable='d'*64
        with patch.object(native_control,'qualified_source',return_value={'source_zip_sha256':executable}),\
                patch.object(f4full_measure,'require_pair'),patch.object(f4_m5_precreate,'require_pass'):
            a.install_executable_join(db,shared,executable_sha256=executable,now_ms=stamp)
        f.require(a.financial_source(db,token=a.WORKER_TOKEN,executable_sha256=executable)
            ==a.parent.cpu.terms.ORIGINAL_ZIP,'F4EXACT_ALL_INDEPENDENT_EXECUTABLE_JOINS_IN_RAM')
        try:a.financial_source(db,token=a.WORKER_TOKEN,executable_sha256='e'*64)
        except f.Refused:pass
        else:raise ValueError('F4EXACT_DIFFERENT_EXECUTABLE_MUST_BE_REFUSED')
        a.settle_preparation(db,now_ms=stamp)
        f.require(db.execute('SELECT state,actual,fault FROM reservations WHERE token=?',(a.parent.TOKEN,)).fetchone()
            ==('FAILED',f.encoded(a.parent.PREP).decode(),a.PARENT_FAILURE),
            'F4EXACT_OLD5000_FULL_FAILED_NO_REFUND')
        a.settle_cpu(db,now_ms=stamp)
        f.require(db.execute('SELECT state,gets,response FROM reservations WHERE token=?',(a.WORKER_TOKEN,)).fetchone()
            ==('PENDING',0,0),'F4EXACT_ORIGINAL_WORKER_UNTOUCHED_AFTER_PREP')
        db.execute("UPDATE meta SET stop_reason='RAM_CLONE_STOP' WHERE id=1")
        try:f._meta(db,a.BINDING,stamp)
        except f.Refused:pass
        else:raise ValueError('F4EXACT_MUTABLE_STOP_MUST_REMAIN_LIVE')
        return dict(status='REAL_ORIGINAL_RAM_CLONES_PASS',before=before,original_rows=len(rows),
            original_shared_rows=len(mirror),rows_sha256=old.sha(f.encoded(rows)),pending_before_settlement=expected_pending,
            original_open_mode='ro',old_prep_full_failed=True,new_prep_full_charged=True,
            combined_cpu_millis=12000000,shared_caps=report['caps'],provider_requests=0,
            authority_sha256=receipt['sha256'],independent_joins_ram_only=True,
            hypothetical_qualification_not_actual_pass=True)
def begin():
    from tools.okx_overnight import f4commission_control as ctl,n04_budget as daily,f4r_stop,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    from tools import f4_cpu_chain_20261126 as chain
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(a.selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_SQLITE_EXACT_APPROVED')=='approved','F4EXACT_OWNER_APPROVED_CARD')
    if os.environ.get(c.KEY)==c.DISK_NAME:
        f.require(os.environ.get('PRIMUS_HMD_F4_DISK_READMISSION_APPROVED')=='approved','F4DISK_OWNER_APPROVED_CARD')
    if os.environ.get(c.KEY) in c.METADATA_CONTEXTS:
        f.require(os.environ.get(c.KEY)==c.METADATA_NAME and
            os.environ.get('PRIMUS_HMD_F4_METADATA_PROOF_APPROVED')=='approved','F4META_PRIMARY_OWNER_APPROVED_CARD')
    a.clock(time.time(),initial=True);chain.authenticated();retained=a.retained();plan=a.whole_plan()
    root=c.context()['root'];prior=c.CONTROL/a.parent.ROOT_NAME
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4EXACT_ONE_FRESH_ROOT_NO_MARKET')
    card,source=old.read(old.REPO/a.DOC),old.read(old.REPO/MODULE)
    head=old.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(old.sha(card)==a.PROPOSAL and old.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and old.call(['git','show',head+':'+MODULE])==source,'F4EXACT_COMMITTED_CARD_AND_SOURCE')
    f.require(not old.call(['sudo','-n','docker','ps','--filter','name=primus-hmd-okx-f4-',
        '--format','{{.ID}}']).strip(),'F4EXACT_NO_LIVE_F4_TO_INTERRUPT')
    ctl.activation.host();health=a.health();names=f4full_measure.preflight_names()
    manifest=ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'
    f.require(old.sha(old.read(manifest))==a.MANIFEST,'F4EXACT_UNCHANGED_APPROVED_READ_PIN')
    clone=clones()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
        state=shared.report(now_ms=now());before=headrooms(db)
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None,'F4EXACT_SHARED_QUIESCENT')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        mirror=[tuple(v) for v in shared.db.execute('SELECT * FROM reservations ORDER BY rowid')]
        f.require(old.sha(f.encoded(rows))==a.ROWS and old.sha(old.read(manifest))==a.MANIFEST,
            'F4EXACT_ROWS_AND_READ_PIN_STABLE_BEFORE_REGISTRATION')
        if os.environ.get(c.KEY)==c.METADATA_NAME:
            f.require(root.parent.is_dir() and not root.parent.is_symlink(),'F4META_VERIFIED_COORDINATOR_PARENT')
        root.mkdir(mode=0o700);exclusive_bytes(root/'approved-card.md',card)
        facts=dict(retained=retained,health=health,ram_clones=clone,before=before,
            retained_wait_seconds=a.RETAINED_WAIT+sum(chain.charges()),new_reservations=1,
            provider_requests=0,new_market_starts=0)
        exclusive_json(root/'activation-intent.json',facts)
        receipt=grant(db,shared.db,source_commit=head,source_sha256=old.sha(source),
            retained_sha256=old.sha(f.encoded(facts)),now_ms=now())
        exclusive_json(root/'authority.json',receipt);exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'whole-posted-plan.json',plan);exclusive_json(root/'host-names-preflight.json',names)
        for name in ('previous-read-manifest.json','read-manifest.json','source-audit.json',
            'metadata-handoff-1.json','retained-metadata-handoff.json','memory-wait-first.json'):
            exclusive_bytes(root/name,old.read(prior/name))
        from tools.okx_overnight.f4rewindow_control import bootstrap_contract
        bootstrap_contract(root)
        f.require(rows==a.old_rows(db) and mirror==[tuple(v) for v in shared.db.execute('SELECT * FROM reservations ORDER BY rowid')],
            'F4EXACT_APPEND_ONE_PREP_ONLY_OLD_ROWS_IDENTICAL')
        exclusive_json(root/'activation-result.json',dict(status='OLD_HOLDS_ONE_NEW_PREP_ZERO_GET',
            pending_holds=len(a.original_holds())+1,authority_sha256=receipt['sha256'],old_rows_unchanged=True))
    signal.alarm(0);print(json.dumps(dict(status='OLD_HOLDS_ONE_NEW_PREP_ZERO_GET',root=str(root))))

def metadata_correction():
    """One explicitly diagnosed technical group; no new hold or reused intent."""
    from tools.okx_overnight import f4commission_control as ctl,f4full_measure
    from tools import f4_cpu_chain_20261126 as chain
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(os.environ.get(c.KEY)==c.METADATA_CORRECTED_NAME and
        os.environ.get('PRIMUS_HMD_F4_METADATA_PROOF_APPROVED')=='approved','F4META_CORRECTIVE_OWNER')
    chain.authenticated();a.clock(time.time(),initial=True)
    base=c.CONTROL/a.ROOT_NAME;prior=base/'primary';root=c.context()['root']
    failure=old.read(prior/'STOP.json');diagnosis_raw=old.read(base/'technical-correction.json')
    diagnosis=a.correction_reason(json.loads(diagnosis_raw))
    f.require(diagnosis['failed_sha256']==old.sha(failure) and not root.exists()
        and not c.context()['stage'].exists(),'F4META_EXACT_TERMINAL_FAILURE_NEW_GROUP')
    head=old.call(['git','rev-parse','HEAD']).decode().strip()
    supplement=base/'source-correction-supplement.json'
    if supplement.exists():
        diagnosis=a.correction_source(diagnosis,json.loads(old.read(supplement)),
            diagnosis_sha256=old.sha(diagnosis_raw),head=head)
    f.require(head==diagnosis['source_commit'] and head!=json.loads(old.read(prior/'authority.json'))['authority']['source_commit'],
        'F4META_RECOMMITTED_DIAGNOSED_FIX')
    # Canonical, OOM, accounting, mount and global budget failures cannot be
    # relabelled as technical. Retain all original receipts and inspect states.
    stop=json.loads(failure)
    f.require(not stop.get('accounting_fault') and stop.get('error_type') in ('AssertionError','ValueError','Refused'),
        'F4META_TECHNICAL_FAILURE_NOT_ACCOUNTING')
    message=str(stop.get('message','')).upper()
    f.require(not any(word in message for word in ('OOM','MOUNT','HASH_MISMATCH','PROVENANCE','DATA_QUALITY',
        'READ_CAP','OUTPUT_CAP','DEADLINE','DISK_FLOOR','ACCOUNTING')),'F4META_NO_SAFETY_FAILURE_RELABEL')
    terminal=dict(line.split('=',1) for line in old.call(['sudo','-n','systemctl','show',
        'primus-hmd-okx-f4-metadata-qualify-20261127.service',
        '--property=MainPID,ExecMainStatus,NRestarts']).decode().splitlines())
    f.require(terminal==dict(MainPID='0',ExecMainStatus='1',NRestarts='0'),
        'F4META_PRIMARY_CONTROLLER_ACTUALLY_TERMINAL')
    f.require(not (prior/'action-create-intent.json').exists() and not (prior/'commission-intent.json').exists(),
        'F4META_CORRECTION_BEFORE_ORIGINAL_MARKET')
    for path in prior.rglob('inspect.json'):
        receipt=json.loads(old.read(path));cid=receipt.get('Id')
        if cid:
            actual=json.loads(old.call(['sudo','-n','docker','inspect',cid]))[0]
            f.require(actual['State']['Status']=='exited' and actual['State']['Pid']==0
                and not actual['State']['OOMKilled'] and actual['RestartCount']==0,'F4META_CORRECTION_ALL_TERMINAL')
    f.require(not old.call(['sudo','-n','docker','ps','--filter','name=primus-hmd-f4-',
        '--format','{{.ID}}']).strip(),'F4META_NO_CONCURRENT_QUALIFICATION')
    ctl.activation.host();a.health()
    f.require(old.sha(old.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4META_CORRECTION_UNCHANGED_MANIFEST')
    with ctl.original_db() as db:a.pending(db,now_ms=now())
    root.mkdir(mode=0o700)
    for name in ('approved-card.md','authority.json','action-plan.json','whole-posted-plan.json',
        'previous-read-manifest.json','read-manifest.json','source-audit.json','metadata-handoff-1.json',
        'retained-metadata-handoff.json','memory-wait-first.json'):
        exclusive_bytes(root/name,old.read(prior/name))
    exclusive_json(root/'host-names-preflight.json',f4full_measure.preflight_names())
    exclusive_json(root/'technical-correction-witness.json',diagnosis)
    from tools.okx_overnight.f4rewindow_control import bootstrap_contract
    bootstrap_contract(root)
    exclusive_json(root/'activation-result.json',dict(status='ONE_TECHNICAL_CORRECTION_SAME_PREP',new_reservations=0,
        old_failure_sha256=old.sha(failure),provider_requests=0,new_market_starts=0))
    signal.alarm(0)

if __name__=='__main__':
    import sys
    if sys.argv[1:]==['clones']:print(json.dumps(clones()))
    elif sys.argv[1:]==['begin']:
        if os.environ.get(c.KEY)==c.CLOSEOUT_28_NAME:
            from tools.okx_overnight.f4closeout28_control import begin as closeout_begin
            closeout_begin()
        elif os.environ.get(c.KEY)==c.REENTRY_NAME:
            from tools.okx_overnight.f4reentry_control import begin as reentry_begin
            reentry_begin()
        elif os.environ.get(c.KEY)==c.METADATA_CORRECTED_NAME:metadata_correction()
        else:begin()
    elif len(sys.argv)==2:
        from tools.okx_overnight.f4rewindow_control import run
        f.require(a.selected() and sys.argv[1] in a.plan()['actions'],'F4EXACT_APPROVED_ACTION');run(sys.argv[1])
    else:raise ValueError('F4EXACT_EXACT_ACTION')
