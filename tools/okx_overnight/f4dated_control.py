"""Dated successor preparation and metered OFFLINE actions only.

No import side effects. No market launcher, automatic retry, image build,
financial WORKER reservation, old ZIP edit, or consumer installation.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import time
from tools.okx_overnight import f4dated_authority as a, f4r_context as c, f_finish_budget as f
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json

MODULE = 'tools/okx_overnight/f4dated_control.py'
REPO = Path('/srv/primus/src/historical-market-data')
OLD_UNIT = 'primus-hmd-okx-f4-host-prestart-20261125.service'


def call(args): return subprocess.check_output(args, cwd=REPO, timeout=30)
def sha(raw): return hashlib.sha256(raw).hexdigest()
def read(path):
    from tools.okx_overnight.f4rewindow_control import read
    return read(path)


def owner():
    f.require(a.selected() and os.getuid()==os.geteuid()==1000 and
        os.environ.get('PRIMUS_HMD_F4_DATED_APPROVED')=='approved', 'F4DATED_EXACT_APPROVED_OWNER_CONTEXT')


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4commission_control as ctl, f4r_stop, n04_budget as daily, f4full_measure
    from tools.okx_overnight.f4r_authority import immutable_record
    from tools import f4_host_recovery_20261125 as host
    from tools.okx_overnight import f4dated_manifest as bridge, f4_daily_audit as audit
    owner(); enforce(memory_bytes=f.GIB)
    resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    a.clock(time.time(),initial=True)
    root=c.context()['root'];old=c.CONTROL/a.parent.ROOT_NAME
    f.require(not root.exists() and not c.context()['stage'].exists(), 'F4DATED_ONE_NEW_ROOT_UNUSED_STAGE')
    card,source=read(REPO/a.DOC),read(REPO/MODULE)
    head=call(['git','rev-parse','HEAD']).decode().strip()
    f.require(sha(card)==a.PROPOSAL and call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card and
        call(['git','show',head+':'+MODULE])==source, 'F4DATED_EXACT_COMMITTED_CARD_AND_SOURCE')
    terminal=dict(line.split('=',1) for line in call(['sudo','-n','systemctl','show',OLD_UNIT,
        '--property=ActiveState,MainPID,ExecMainStatus,NRestarts,ExecMainExitTimestamp']).decode().splitlines())
    f.require(all(terminal[k]==v for k,v in dict(ActiveState='failed',MainPID='0',ExecMainStatus='1',NRestarts='0').items()),
        'F4DATED_OLD_METADATA_WAITER_TERMINAL_NO_STOP_NEEDED')
    failure=read(host.RECOVERY/'commissioning.err')
    f.require(b'F4SINGLE_CHAIN_INITIAL_HARD_FIT' in failure, 'F4DATED_AUTHENTICATED_PRETRANSPORT_HANDOFF_FAILURE')
    active=call(['sudo','-n','docker','ps','--filter','name=primus-hmd-okx-f4-','--format','{{.ID}}'])
    f.require(not active.strip(), 'F4DATED_NO_ACTUAL_F4_WORKER_TO_INTERRUPT')
    bridge_card = read(REPO/bridge.DOC)
    f.require(sha(bridge_card) == bridge.PROPOSAL and
        call(['git','show',bridge.CARD_COMMIT+':'+bridge.DOC]) == bridge_card,
        'F4DATED_APPROVED_READ_PIN_AMENDMENT_COMMITTED')
    manifest_path = ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'
    previous = read(old/'read-manifest.json')
    current, source_audit = read(manifest_path), read(audit.AUDIT_PATH)
    reconciliation = bridge.compare(previous,current,source_audit,now_ms=ctl.now())
    bridge.validate(reconciliation)
    names = f4full_measure.preflight_names()
    ctl.activation.host();health=a.health()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        state=shared.report(now_ms=ctl.now())
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None and
            state['historical_stop_acknowledged'], 'F4DATED_SHARED_CLEAN_KEEP_ALL_OLD_DEBITS')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        totals=f._totals(db);whole=ctl.whole(dict(charged=totals));local=f._totals(db,'F4')
        for used,caps in ((totals,a.FINITE_CAPS),(whole,a.WHOLE_CAPS),
                (local,dict(zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP)))):
            f.require(all(used[k]+a.PREP[k]<=v for k,v in caps.items()), 'F4DATED_OLD_FULL_COSTS_PLUS_NEW_PREP_FIT')
        facts=dict(terminal=terminal,old_handoff_failure_sha256=sha(failure),
            financial_rows_sha256=sha(f.encoded(before)),shared_report=state,health=health,
            original_zip_sha256=sha(read(host.STAGE/'source.zip')),
            old_commissioning_intent_sha256=sha(read(host.RECOVERY/'commissioning-intent.json')))
        f.require(facts['original_zip_sha256']==host.ZIP, 'F4DATED_KEEP_ORIGINAL_FINANCIAL_ZIP')
        f.require(read(manifest_path)==current and read(audit.AUDIT_PATH)==source_audit,
            'F4DATED_READ_SNAPSHOT_STABLE_BEFORE_ANY_AUTHORITY_WRITE')
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card)
        exclusive_bytes(root/'approved-read-pin-amendment.md',bridge_card)
        exclusive_bytes(root/'financial-read-manifest.json',previous)
        exclusive_bytes(root/'read-manifest.json',current)
        exclusive_bytes(root/'source-audit.json',source_audit)
        exclusive_json(root/'read-pin-reconciliation.json',reconciliation)
        exclusive_json(root/'activation-intent.json',dict(facts=facts,source_commit=head,prep=a.PREP,
            old_costs_reset=False,provider_requests=0,new_market_starts=0))
        receipt=a.install(db,source_commit=head,source_sha256=sha(source),
            retained_sha256=sha(f.encoded(facts)),read_reconciliation=reconciliation,now_ms=ctl.now())
        exclusive_json(root/'authority.json',receipt)
        # Exact same additive witness in both original ledgers. Neither old
        # policy hash nor old shared authority is changed.
        with f.transaction(shared.db):
            immutable_record(shared.db,bridge.TABLE,reconciliation)
            immutable_record(shared.db,a.TABLE,receipt['authority'])
        f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha=sha(source),budget=a.PREP,now_ms=ctl.now(),temp_peak_bytes=2*f.GIB)
        a.pending(db,now_ms=ctl.now())
        exclusive_json(root/'action-plan.json',a.plan())
        exclusive_json(root/'host-names-preflight.json',names)
        from tools.okx_overnight.f4rewindow_control import bootstrap_contract
        bootstrap_contract(root)
        for name in ('previous-read-manifest.json',
                     'metadata-handoff-1.json','retained-metadata-handoff.json'):
            exclusive_bytes(root/name,read(old/name))
        exclusive_json(root/'clock.json',dict(first_epoch=a.FIRST,prep_end_epoch=a.PREP_END,
            deadline_epoch=a.DEADLINE,clock_reset=False))
        exclusive_json(root/'activation-result.json',dict(status='DATED_SOURCE_PREP_RESERVED_NO_MARKET',
            authority_sha256=receipt['sha256'],old_rows_unchanged=(before==db.execute(
                'SELECT * FROM reservations WHERE token != ? ORDER BY rowid',(a.TOKEN,)).fetchall()),
            finite=f.status(db,binding=a.BINDING,now_ms=ctl.now()),shared=shared.report(now_ms=ctl.now())))
    signal.alarm(0)
    print(json.dumps(dict(status='DATED_SOURCE_PREP_RESERVED_NO_MARKET',root=str(root))))


def action(name):
    owner()
    f.require(name in a.plan()['actions'], 'F4DATED_ONLY_APPROVED_OFFLINE_ACTION')
    # Existing ordered action meter, independent kernel profile and native /
    # full-density readers are reused; no old PASS is substituted.
    from tools.okx_overnight import f4rewindow_control as common
    return common.run(name)


if __name__=='__main__':
    import sys
    if sys.argv[1:]==['begin']:begin()
    elif len(sys.argv)==2:action(sys.argv[1])
    else:raise ValueError('F4DATED_EXACT_ACTION')
