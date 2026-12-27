"""Metered clock-only registration and read-only-original RAM preflight."""
import json
import os
import resource
import signal
import sqlite3
import time
from contextlib import closing
from tools.okx_overnight import f4cpuclock as a,f4r_context as c,f_finish_budget as f,f4dated_control as old
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
if os.environ.get(c.KEY)==c.CPU_CLOCK_REPAIR_NAME:
    from tools.okx_overnight import f4cpuclock_repair as a
if os.environ.get(c.KEY)==c.BINDING_CONTINUATION_NAME:
    from tools.okx_overnight import f4binding_continuation as a

MODULE='tools/okx_overnight/f4cpuclock_control.py'
RETAINED_FOLDER=c.CONTROL/'f4-cpu-contract-controller-20261126-readmission-v1'
PINS={
 'authority.json':'a3b2a394bba21522fd0c1f32bc734bf894a32f4df2b646188fb0cf48fdcadfca',
 'begin-entry.json':'cae8428ac010fd8a074ff8db42e49f8098f8c6b4ab49f1561bc95cdd27d62811',
 'begin-queue-intent.json':'37aa49c5ea185023fab8063079d767a65c3e850d0cd729240f04ec9923fa06af',
 'begin-queue-result.json':'7ebb772d8a4e52d00cc76bd024747c6f3decf4f9f49e9db8dea31d0f4819208a',
 'begin-slot-wait-debit.json':'23410be6f94df8409e51bd2d977cca9d99d327a5425b45f029e1d1bb77a0e0d4',
 'freeze_a-entry.json':'8ad93d806fef9cdb5724825713ecc08a7fdec877a724fd3f078576343e10990c',
 'freeze_a-queue-intent.json':'101e7ff7bf5567965c7122f1a669f560c4abfac832570037a77b9a3ff308b6e6',
 'freeze_a-queue-result.json':'7ebb772d8a4e52d00cc76bd024747c6f3decf4f9f49e9db8dea31d0f4819208a',
 'freeze_a-slot-wait-debit.json':'bbf844082822af1907696004706c94a8c2bb1c79166f917ee56159bb6dee05cb'}
ROOT_PINS={
 'authority.json':'201f2e119e7b050223ec0b496e29b7015b0b02619d950c5dbfd12b85a9eb0b50',
 'activation-result.json':'ab04e96a730f81771fe3f083aca2353cf741ea26a95a1b65ca3059407867b3c9',
 'action-freeze_a-result.json':'664cac57404af80ec65c749dfde9f411729462e2f66578d67f8031dcd651ead5',
 'native-132-2g/config.json':'7204bfd6bab6a88d862f90a945fa823b78eb19b72e6c092df095620f1e01ce14',
 'native-132-2g/source.zip':'72b727644a57f4bc62ac52b197cb6ba0628b78b0ada785741490288d02749630'}

def now():return int(time.time()*1000)
def retained_initial_clock():
    root=c.CONTROL/'f4-worker-cpu-completion-20261126-v1'
    f.require({p.name for p in RETAINED_FOLDER.iterdir()}==set(PINS)
        and all(old.sha(old.read(RETAINED_FOLDER/k))==v for k,v in PINS.items())
        and all(old.sha(old.read(root/k))==v for k,v in ROOT_PINS.items()),
        'F4CPUCLOCK_EVERY_OLD_CONTROLLER_AND_FROZEN_PIN')
    f.require(not (root/'STOP.json').exists() and not list(root.glob('native-*-*g/native-start-intent.json'))
        and not list(root.glob('full-density-*/*/intent.json')) and not (root/'action-create-intent.json').exists()
        and not (root/'commission-intent.json').exists() and not (root/'resource-admission-attempt.json').exists(),
        'F4CPUCLOCK_ALL_INITIAL_STARTS_AND_ONE_RAM_WINDOW_UNUSED')
    return dict(controller_files_sha256=dict(PINS),root_files_sha256=dict(ROOT_PINS),
        additional_wait_seconds=3757,retained_total_wait_seconds=8034)
def retained():
    if os.environ.get(c.KEY)==c.BINDING_CONTINUATION_NAME:return a.retained()
    if os.environ.get(c.KEY)==c.CPU_CLOCK_REPAIR_NAME:return a.retained()
    return retained_initial_clock()
def grant(db,shared,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    receipt=a.install(db,source_commit=source_commit,source_sha256=source_sha256,
        retained_sha256=retained_sha256,now_ms=now_ms)
    with f.transaction(shared):immutable_record(shared,a.TABLE,receipt['authority'])
    a.pending(db,now_ms=now_ms);return receipt
def clones():
    from tools.okx_overnight import f4commission_control as ctl,n04_budget as daily,f4r_stop
    with closing(sqlite3.connect(':memory:',isolation_level=None)) as db,closing(sqlite3.connect(':memory:',isolation_level=None)) as shared:
        for path,target in ((ctl.activation.RUN/'budget.sqlite',db),(ctl.SHARED/'ledger.sqlite',shared)):
            with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as original:
                original.execute('PRAGMA query_only=ON');original.backup(target)
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        shared_rows=shared.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        receipt=grant(db,shared,source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64,now_ms=now())
        state=f.status(db,binding=a.BINDING,now_ms=now());shared.row_factory=sqlite3.Row
        report=daily.status(shared,binding=f4r_stop.SHARED_BINDING,policy=f4r_stop.SHARED_POLICY,now_ms=now())
        f.require(state['pending']==6 and a.worker_limit(db)['cpu_millis']==12000000
            and report['pending_reservations']==0 and report['stop_reason'] is None,
            'F4CPUCLOCK_REAL_FINANCIAL_SPARSE_MUTABLE_GATES')
        f.require(rows==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
            and shared_rows==[tuple(v) for v in shared.execute('SELECT * FROM reservations ORDER BY rowid')],
            'F4CPUCLOCK_REAL_ORIGINALS_NO_ROW_CHANGE')
        a.settle_preparation(db,now_ms=now());a.settle_cpu(db,now_ms=now())
        f.require(db.execute('SELECT state FROM reservations WHERE token=?',(a.WORKER_TOKEN,)).fetchone()==('PENDING',),
            'F4CPUCLOCK_NO_SECOND_OR_SETTLED_WORKER')
        return dict(status='CLOCK_REAL_ORIGINAL_RAM_CLONES_PASS',rows=len(rows),shared_rows=len(shared_rows),
            rows_sha256=old.sha(f.encoded(rows)),pending=state['pending'],shared=report,provider_requests=0,
            combined_cpu_millis=12000000,authority_sha256=receipt['sha256'])
def begin():
    from tools.okx_overnight import f4commission_control as ctl,n04_budget as daily,f4r_stop,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    from tools import f4_cpu_chain_20261126 as chain
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    f.require(a.selected() and os.getuid()==os.geteuid()==1000 and
        os.environ.get('PRIMUS_HMD_F4_CPU_CLOCK_APPROVED')=='approved','F4CPUCLOCK_EXPLICIT_OWNER')
    a.clock(time.time(),initial=True);chain.authenticated();facts=retained()
    if os.environ.get(c.KEY) in c.CPU_REPAIR_CONTEXTS:facts=dict(facts,correction_fit=a.correction_fit())
    root=c.context()['root'];prior=c.CONTROL/a.parent.ROOT_NAME
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4CPUCLOCK_UNUSED_SUCCESSOR_NO_MARKET')
    card,source=old.read(old.REPO/a.DOC),old.read(old.REPO/MODULE)
    commit=old.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(old.sha(card)==a.PROPOSAL and old.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and old.call(['git','show',commit+':'+MODULE])==source,'F4CPUCLOCK_COMMITTED_CARD_AND_SOURCE')
    f.require(not old.call(['sudo','-n','docker','ps','--filter','name=primus-hmd-okx-f4-',
        '--format','{{.ID}}']).strip(),'F4CPUCLOCK_NO_LIVE_F4_WORKER')
    ctl.activation.host();health=a.health();names=f4full_measure.preflight_names()
    f.require(old.sha(old.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4CPUCLOCK_UNCHANGED_APPROVED_READ_MANIFEST')
    read_snapshot=None
    if os.environ.get(c.KEY)==c.BINDING_CONTINUATION_NAME:
        from tools.okx_overnight import f4_daily_audit as audit
        previous=old.read(prior/'read-manifest.json')
        current=old.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
        source_audit=old.read(audit.AUDIT_PATH)
        report=a.reconciliation(previous,current,source_audit,now_ms=now())
        read_snapshot=(previous,current,source_audit,report)
    clone=clones()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
        state=shared.report(now_ms=now());f.require(state['pending_reservations']==0
            and state['stop_reason'] is None,'F4CPUCLOCK_SHARED_CLEAN_BEFORE_AMENDMENT')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        shared_before=[tuple(v) for v in shared.db.execute('SELECT * FROM reservations ORDER BY rowid')]
        if read_snapshot is not None:
            f.require(old.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')==read_snapshot[1]
                and old.read(audit.AUDIT_PATH)==read_snapshot[2],'F4BIND_READ_AUDIT_STABLE_BEFORE_WRITE')
        root.mkdir(mode=0o700);exclusive_bytes(root/'approved-card.md',card)
        facts=dict(facts,health=health,ram_clones=clone,retained_wait_seconds=a.RETAINED_WAIT+sum(chain.charges()),
            new_reservations=0,provider_requests=0,new_market_starts=0)
        exclusive_json(root/'activation-intent.json',facts)
        receipt=grant(db,shared.db,source_commit=commit,source_sha256=old.sha(source),
            retained_sha256=old.sha(f.encoded(facts)),now_ms=now())
        exclusive_json(root/'authority.json',receipt);exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'whole-posted-plan.json',a.whole_plan());exclusive_json(root/'host-names-preflight.json',names)
        for name in ('previous-read-manifest.json','read-manifest.json','source-audit.json',
                'metadata-handoff-1.json','retained-metadata-handoff.json','memory-wait-first.json'):
            if os.environ.get(c.KEY)==c.BINDING_CONTINUATION_NAME and name in (
                    'previous-read-manifest.json','read-manifest.json','source-audit.json'):continue
            exclusive_bytes(root/name,old.read(prior/name))
        if os.environ.get(c.KEY)==c.BINDING_CONTINUATION_NAME:
            previous,current,source_audit,report=read_snapshot
            exclusive_bytes(root/'previous-read-manifest.json',previous)
            exclusive_bytes(root/'read-manifest.json',current)
            exclusive_bytes(root/'source-audit.json',source_audit)
            exclusive_json(root/'read-reconciliation.json',report)
        from tools.okx_overnight.f4rewindow_control import bootstrap_contract
        bootstrap_contract(root)
        f.require(before==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
            and shared_before==[tuple(v) for v in shared.db.execute('SELECT * FROM reservations ORDER BY rowid')],
            'F4CPUCLOCK_ALL_RESERVATIONS_BYTE_EXACT_AFTER_APPEND')
        exclusive_json(root/'activation-result.json',dict(status='CLOCK_ONLY_SAME_SIX_HOLDS_ZERO_GET',
            authority_sha256=receipt['sha256'],old_rows_unchanged=True))
    signal.alarm(0);print(json.dumps(dict(status='CLOCK_ONLY_SAME_SIX_HOLDS_ZERO_GET',root=str(root))))

if __name__=='__main__':
    import sys
    if sys.argv[1:]==['clones']:print(json.dumps(clones()))
    elif sys.argv[1:]==['begin']:begin()
    elif len(sys.argv)==2:
        from tools.okx_overnight.f4rewindow_control import run
        f.require(a.selected() and sys.argv[1] in a.plan()['actions'],'F4CPUCLOCK_EXACT_ACTION');run(sys.argv[1])
    else:raise ValueError('F4CPUCLOCK_EXACT_COMMAND')
