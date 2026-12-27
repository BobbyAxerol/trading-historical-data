"""One approved correction, same PREP; no import-time IO or background retry."""
import json
import os
import resource
import signal
import time
from tools.okx_overnight import f4dated_recovery as a,f4dated_control as old,f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

MODULE='tools/okx_overnight/f4dated_recovery_control.py'


def begin():
    from tools.okx_overnight import f4commission_control as ctl,n04_budget as daily,f4r_stop,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.f4r_authority import immutable_record
    f.require(a.selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_DATED_RECOVERY_APPROVED')=='approved'
        and os.environ.get('PRIMUS_HMD_F4_DATED_BOOTSTRAP_ROUTING_APPROVED')=='approved',
        'F4DATED_RECOVERY_EXACT_APPROVED_OWNER')
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    a.clock(time.time(),initial=True);root=c.context()['root'];prior=c.CONTROL/a.parent.ROOT_NAME
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4DATED_RECOVERY_UNUSED_ROOT_AND_STAGE')
    card=old.read(old.REPO/a.DOC);source=old.read(old.REPO/MODULE)
    commit=old.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(old.sha(card)==a.PROPOSAL and old.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and old.call(['git','show',commit+':'+MODULE])==source,'F4DATED_RECOVERY_COMMITTED_CARD_SOURCE')
    routing=old.read(old.REPO/a.ROUTING_DOC)
    f.require(old.sha(routing)==a.ROUTING_PROPOSAL
        and old.call(['git','show',a.ROUTING_COMMIT+':'+a.ROUTING_DOC])==routing,
        'F4DATED_RECOVERY_SEPARATE_BOOTSTRAP_ROUTING_APPROVAL')
    for name,pin in a.FAILURES.items():
        f.require(old.sha(old.read(prior/name))==pin,'F4DATED_RECOVERY_KEEP_FAILED124_EXACT')
    result=json.loads(old.read(prior/'native-124-2g/result.json'))
    f.require(result['status']=='STOP_RETAINED' and result['report']['tests_run']==1615
        and result['report']['failures']==1 and result['report']['errors']==result['report']['skips']==0
        and not (prior/'native-125-1g').exists()
        and not list(prior.glob('full-density-*/*/intent.json')),'F4DATED_RECOVERY_EXACT_CONSUMED_START')
    actual=json.loads(old.call(['sudo','-n','docker','inspect',result['container_id']]))[0]
    f.require(actual['Id']==result['container_id'] and actual['State']['Status']=='exited'
        and actual['State']['ExitCode']==1 and actual['State']['Pid']==0
        and not actual['State']['OOMKilled'] and actual['RestartCount']==0,
        'F4DATED_RECOVERY_INDEPENDENT_TERMINAL124')
    f.require(not old.call(['sudo','-n','docker','ps','--filter','name=primus-hmd-okx-f4-',
        '--format','{{.ID}}']).strip(),'F4DATED_RECOVERY_NO_LIVE_MARKET')
    ctl.activation.host();health=a.health();names=f4full_measure.preflight_names()
    f.require(old.sha(old.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4DATED_RECOVERY_SAME_APPROVED_READ_PIN')
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        a.parent.pending(db,now_ms=ctl.now());state=shared.report(now_ms=ctl.now())
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None,
            'F4DATED_RECOVERY_SHARED_QUIESCENT')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        f.require(a.whole_plan()['cpu_millis']<=a.PREP['cpu_millis']
            and a.whole_plan()['read_bytes']<=a.PREP['read_bytes']
            and a.whole_plan()['output_bytes']<=a.PREP['output_bytes'],'F4DATED_RECOVERY_FULL_RETAINED_PLAN_FIT')
        root.mkdir(mode=0o700);exclusive_bytes(root/'approved-card.md',card)
        exclusive_bytes(root/'approved-bootstrap-routing.md',routing)
        exclusive_json(root/'retained-bootstrap-failure.json',dict(status='STOP_RETAINED',
            source_commit='6b5c20b',message='F_FIXED_DEADLINE',witness_registered=False,
            native_starts=0,provider_requests=0,full_upper=a.expected()['retained_failed_bootstrap_upper']))
        facts=dict(failed_evidence=a.FAILURES,actual_container=actual['Id'],health=health,
            financial_rows_sha256=old.sha(f.encoded(before)),provider_requests=0,new_reservations=0)
        exclusive_json(root/'activation-intent.json',facts)
        receipt=a.install(db,source_commit=commit,source_sha256=old.sha(source),
            retained_sha256=old.sha(f.encoded(facts)),now_ms=ctl.now())
        with f.transaction(shared.db):immutable_record(shared.db,a.TABLE,receipt['authority'])
        exclusive_json(root/'authority.json',receipt)
        exclusive_json(root/'action-plan.json',a.plan());exclusive_json(root/'whole-posted-plan.json',a.whole_plan())
        exclusive_json(root/'host-names-preflight.json',names)
        from tools.okx_overnight.f4rewindow_control import bootstrap_contract
        bootstrap_contract(root)
        for name in ('previous-read-manifest.json','read-manifest.json','source-audit.json',
                     'metadata-handoff-1.json','retained-metadata-handoff.json'):
            exclusive_bytes(root/name,old.read(prior/name))
        a.pending(db,now_ms=ctl.now())
        f.require(before==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
            'F4DATED_RECOVERY_ALL_ORIGINAL_ROWS_UNCHANGED')
        exclusive_json(root/'activation-result.json',dict(status='CORRECTION_WITNESS_NO_NEW_HOLDS_OR_GET',
            authority_sha256=receipt['sha256'],source_commit=commit,whole_posted=a.whole_plan(),
            original_rows_unchanged=True,shared=state))
    signal.alarm(0);print(json.dumps(dict(status='CORRECTION_WITNESS_NO_NEW_HOLDS_OR_GET',root=str(root))))


if __name__=='__main__':
    import sys
    if sys.argv[1:]==['begin']:begin()
    elif len(sys.argv)==2:
        from tools.okx_overnight import f4rewindow_control as actions
        f.require(a.selected() and sys.argv[1] in a.plan()['actions'],'F4DATED_RECOVERY_EXACT_OFFLINE_ACTION')
        actions.run(sys.argv[1])
    else:raise ValueError('F4DATED_RECOVERY_EXACT_ACTION')
