"""CPU-only financial successor and read-only RAM-clone preflight.

No payload/provider IO. Activation is explicit and under the ordinary slot.
All original financial/shared rows and immutable witnesses are retained.
"""
import hashlib
import json
import os
import resource
import signal
import sqlite3
import time
from contextlib import closing
from tools.okx_overnight import f4cpu as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight import f4dated_control as old
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

MODULE='tools/okx_overnight/f4cpu_control.py'
def now():return int(time.time()*1000)
def grant(db,shared,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    receipt=a.install(db,source_commit=source_commit,source_sha256=source_sha256,
        retained_sha256=retained_sha256,now_ms=now_ms)
    with f.transaction(shared):immutable_record(shared,a.TABLE,receipt['authority'])
    for token,kind,cap in ((a.TOKEN,'PREP',a.PREP),(a.CPU_TOKEN,'CPU_SUPPLEMENT',a.SUPPLEMENT)):
        f.reserve(db,binding=a.BINDING,token=token,stage='F4',kind=kind,
            source_sha=source_sha256,budget=cap,now_ms=now_ms,temp_peak_bytes=2*f.GIB)
    a.pending(db,now_ms=now_ms);return receipt

def headrooms(db):
    from tools.okx_overnight import f4commission_control as ctl
    totals=f._totals(db);whole=ctl.whole(dict(charged=totals));local=f._totals(db,'F4')
    for used,cap in ((totals,a.FINITE_CAPS),(whole,a.WHOLE_CAPS),
        (local,dict(zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP)))):
        f.require(all(used[k]+a.ADDITION[k]<=v for k,v in cap.items()),'F4CPU_ALL_OLD_COSTS_PLUS_FULL_ADDITION_FIT')
    return dict(finite=totals,whole=whole,stage=local)

def clones():
    """Open original ledgers mode=ro; every write targets RAM only."""
    from tools.okx_overnight import f4commission_control as ctl,n04_budget as daily,f4r_stop
    paths=(ctl.activation.RUN/'budget.sqlite',ctl.SHARED/'ledger.sqlite')
    with closing(sqlite3.connect(':memory:',isolation_level=None)) as db,closing(sqlite3.connect(':memory:',isolation_level=None)) as shared:
        for path,target in zip(paths,(db,shared)):
            with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as origin:
                origin.execute('PRAGMA query_only=ON');origin.backup(target)
        old_rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        shared_rows=shared.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        stamp=now();before=headrooms(db)
        receipt=grant(db,shared,source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64,now_ms=stamp)
        state=f.status(db,binding=a.BINDING,now_ms=stamp)
        f.require(state['pending']==6 and a.worker_limit(db)['cpu_millis']==12000000,'F4CPU_REAL_CLONE_SIX_HOLDS_AND_LINKED_CPU')
        shared.row_factory=sqlite3.Row
        report=daily.status(shared,binding=f4r_stop.SHARED_BINDING,policy=f4r_stop.SHARED_POLICY,now_ms=stamp)
        f.require(report['pending_reservations']==0 and report['stop_reason'] is None,'F4CPU_REAL_SPARSE_REPORT_MUTABLE_GATES')
        for token in (a.TOKEN,a.CPU_TOKEN):
            try:f.note_get(db,binding=a.BINDING,token=token,now_ms=stamp)
            except f.Refused:pass
            else:raise ValueError('F4CPU_ZERO_GET_GRANTS_CANNOT_TRANSPORT')
        f.require(old_rows==a.old_rows(db) and shared_rows==[tuple(v) for v in shared.execute('SELECT * FROM reservations ORDER BY rowid')],
            'F4CPU_REAL_CLONES_KEEP_EVERY_ORIGINAL_ROW')
        a.settle_preparation(db,now_ms=stamp);a.settle_cpu(db,now_ms=stamp)
        f.require(db.execute('SELECT state FROM reservations WHERE token=?',(a.WORKER_TOKEN,)).fetchone()[0]=='PENDING',
            'F4CPU_SUPPLEMENT_SETTLEMENT_DOES_NOT_CREATE_OR_SETTLE_WORKER')
        # Generate STOP in the RAM clone only; it must block subsequent IO.
        db.execute("UPDATE meta SET stop_reason='RAM_CLONE_STOP' WHERE id=1")
        try:f.note_get(db,binding=a.BINDING,token=a.WORKER_TOKEN,now_ms=stamp)
        except f.Refused:pass
        else:raise ValueError('F4CPU_REAL_CLONE_STOP_MUST_BLOCK_GET')
        return dict(status='REAL_ORIGINAL_RAM_CLONES_PASS',before=before,
            new_pending_holds=6,combined_cpu_millis=12000000,shared_caps=report['caps'],
            original_rows=len(old_rows),original_shared_rows=len(shared_rows),originals_opened_read_only=True,
            original_financial_rows_sha256=old.sha(f.encoded(old_rows)),provider_requests=0)

def begin():
    from tools.okx_overnight import f4commission_control as ctl,n04_budget as daily,f4r_stop,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    from tools import f4_cpu_chain_20261126 as chain
    f.require(a.selected() and os.getuid()==os.geteuid()==1000 and
        os.environ.get('PRIMUS_HMD_F4_CPU_APPROVED')=='approved','F4CPU_EXPLICIT_OWNER')
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    a.clock(time.time(),initial=True);root=c.context()['root'];prior=c.CONTROL/a.parent.ROOT_NAME
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4CPU_ONE_UNUSED_ROOT_AND_MARKET_STAGE')
    card,source=old.read(old.REPO/a.DOC),old.read(old.REPO/MODULE)
    head=old.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(old.sha(card)==a.PROPOSAL and old.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and old.call(['git','show',head+':'+MODULE])==source,'F4CPU_COMMITTED_CARD_AND_IMPLEMENTATION')
    f.require(not old.call(['sudo','-n','docker','ps','--filter','name=primus-hmd-okx-f4-',
        '--format','{{.ID}}']).strip(),'F4CPU_NO_RUNNING_F4_WORKER')
    f.require(not (prior/'action-create-intent.json').exists() and not (prior/'commission-intent.json').exists()
        and old.sha(old.read(prior/'slot-wait-completion/STOP.json'))==
        '02833fedb73e011433f50aff1592464015cdaaf1fa3c96a2c5bb644c01b06d75',
        'F4CPU_UNCONSUMED_CREATE_AND_RETAINED_PRE_MARKET_STOP')
    chain.authenticated();retained=chain.predecessor_witness()
    ctl.activation.host();health=a.health();names=f4full_measure.preflight_names()
    f.require(old.sha(old.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4CPU_SAME_APPROVED_READ_MANIFEST')
    clone=clones()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
        before=headrooms(db);a.parent.pending(db,now_ms=now());state=shared.report(now_ms=now())
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None,'F4CPU_SHARED_QUIESCENT')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        root.mkdir(mode=0o700);exclusive_bytes(root/'approved-card.md',card)
        facts=dict(before=before,health=health,ram_clones=clone,old_rows_sha256=old.sha(f.encoded(rows)),
            retained_wait_seconds=a.RETAINED_WAIT+sum(chain.charges()),
            retained_pre_admission=retained,provider_requests=0,new_market_starts=0,
            retained_stop_sha256=old.sha(old.read(prior/'slot-wait-completion/STOP.json')))
        exclusive_json(root/'activation-intent.json',facts)
        receipt=grant(db,shared.db,source_commit=head,source_sha256=old.sha(source),
            retained_sha256=old.sha(f.encoded(facts)),now_ms=now())
        exclusive_json(root/'authority.json',receipt);exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'whole-posted-plan.json',a.whole_plan());exclusive_json(root/'host-names-preflight.json',names)
        for name in ('previous-read-manifest.json','read-manifest.json','source-audit.json',
            'metadata-handoff-1.json','retained-metadata-handoff.json','memory-wait-first.json'):
            exclusive_bytes(root/name,old.read(prior/name))
        from tools.okx_overnight.f4rewindow_control import bootstrap_contract
        bootstrap_contract(root)
        f.require(rows==a.old_rows(db),'F4CPU_ALL_OLD_ROWS_IDENTICAL_AFTER_ACTIVATION')
        exclusive_json(root/'activation-result.json',dict(status='SIX_HOLDS_LINKED_CPU_ZERO_GET',
            authority_sha256=receipt['sha256'],finite=f.status(db,binding=a.BINDING,now_ms=now()),
            shared=shared.report(now_ms=now()),old_rows_unchanged=True))
    signal.alarm(0);print(json.dumps(dict(status='SIX_HOLDS_LINKED_CPU_ZERO_GET',root=str(root))))

if __name__=='__main__':
    import sys
    if sys.argv[1:]==['clones']:print(json.dumps(clones()))
    elif sys.argv[1:]==['begin']:begin()
    elif len(sys.argv)==2:
        from tools.okx_overnight.f4rewindow_control import run
        f.require(a.selected() and sys.argv[1] in a.plan()['actions'],'F4CPU_EXACT_APPROVED_ACTION');run(sys.argv[1])
    else:raise ValueError('F4CPU_EXACT_COMMAND')
