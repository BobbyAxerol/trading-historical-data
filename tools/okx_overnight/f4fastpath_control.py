"""Single approved fastpath activation; no import-time ledger/container IO."""
import json
import os
import resource
import signal
import time
from tools.okx_overnight import f4fastpath as a,f4dated_control as old,f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

MODULE='tools/okx_overnight/f4fastpath_control.py'

def terminal(result,exit_code):
    actual=json.loads(old.call(['sudo','-n','docker','inspect',result['container_id']]))[0]
    f.require(actual['Id']==result['container_id'] and actual['State']['Status']=='exited'
        and actual['State']['ExitCode']==exit_code and actual['State']['Pid']==0
        and not actual['State']['OOMKilled'] and actual['RestartCount']==0,
        'F4FASTPATH_ACTUAL_PREDECESSOR_TERMINAL')
    return actual['Id']

def begin():
    from tools.okx_overnight import f4commission_control as ctl,n04_budget as daily,f4r_stop,f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.f4r_authority import immutable_record
    f.require(a.selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_FASTPATH_APPROVED')=='approved','F4FASTPATH_EXACT_OWNER')
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(95,100));signal.alarm(180)
    a.clock(time.time(),initial=True);root=c.context()['root'];prior=c.CONTROL/a.previous.ROOT_NAME
    f.require(not root.exists() and not c.context()['stage'].exists(),'F4FASTPATH_UNUSED_ROOT_AND_STAGE')
    card=old.read(old.REPO/a.DOC);source=old.read(old.REPO/MODULE)
    commit=old.call(['git','rev-parse','HEAD']).decode().strip()
    f.require(old.sha(card)==a.PROPOSAL and old.call(['git','show',a.CARD_COMMIT+':'+a.DOC])==card
        and old.call(['git','show',commit+':'+MODULE])==source,'F4FASTPATH_COMMITTED_CARD_SOURCE')
    for name,pin in a.FAILURES.items():
        f.require(old.sha(old.read(prior/name))==pin,'F4FASTPATH_EXACT_FAILED_MATCHING_EVIDENCE')
    failed=json.loads(old.read(prior/'full-density-clock-corrected/finite/result.json'))
    cid=terminal(dict(container_id='c2ffb906c7f7032e19f76a52916425e6db5c059859aa7f532831b02362f9396a'),1)
    f.require(failed['status']!='PASS' and not (prior/'full-density-clock-corrected/ongoing/intent.json').exists(),
        'F4FASTPATH_KEEP_FAILED_FINITE_AND_UNUSED_ONGOING')
    natives=[]
    for folder in ('native-126-2g','native-127-1g'):
        result=json.loads(old.read(prior/folder/'result.json'))
        f.require(result['status']=='PASS','F4FASTPATH_RETAIN_OLD_NATIVE_PASS')
        natives.append(terminal(result,0))
        f.require(old.sha(old.read(prior/folder/'source.zip'))==
            '59e000dea564caea0db227a97f86c0a2ba491e9085f4bf5a1f202f59a6b39a60',
            'F4FASTPATH_OLD_QUALIFIED_ZIP_UNCHANGED')
    f.require(not old.call(['sudo','-n','docker','ps','--filter','name=primus-hmd-okx-f4-',
        '--format','{{.ID}}']).strip(),'F4FASTPATH_NO_LIVE_MARKET')
    ctl.activation.host();health=a.health();names=f4full_measure.preflight_names()
    f.require(old.sha(old.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4FASTPATH_SAME_APPROVED_READ_PIN')
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        a.predecessor(db);a.holds(db,added=False);state=shared.report(now_ms=ctl.now())
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None,
            'F4FASTPATH_SHARED_QUIESCENT')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        totals=f._totals(db);whole=ctl.whole(dict(charged=totals));local=f._totals(db,'F4')
        for used,caps in ((totals,a.FINITE_CAPS),(whole,a.WHOLE_CAPS),
                (local,dict(zip(('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP)))):
            f.require(all(used[k]+a.PREP[k]<=v for k,v in caps.items()),
                'F4FASTPATH_ALL_OLD_COSTS_PLUS_NEW_PREP_FIT')
        f.require(all(a.whole_plan()[k]<=a.PREP[k] for k in a.PREP if k in a.whole_plan()),
            'F4FASTPATH_COMPLETE_NEW_PLAN_FIT')
        root.mkdir(mode=0o700);exclusive_bytes(root/'approved-card.md',card)
        facts=dict(failed_evidence=a.FAILURES,terminal_container=cid,terminal_natives=natives,health=health,
            financial_rows_sha256=old.sha(f.encoded(before)),provider_requests=0,new_offline_preps=1,
            source_preparation_full_upper=dict(cpu_millis=500000,read_bytes=8*f.GIB,output_bytes=256*1024**2),
            original_failed_prep_retained=a.parent.PREP,source_prep_first_epoch=a.SOURCE_PREP_FIRST)
        exclusive_json(root/'activation-intent.json',facts)
        receipt=a.install(db,source_commit=commit,source_sha256=old.sha(source),
            retained_sha256=old.sha(f.encoded(facts)),now_ms=ctl.now())
        with f.transaction(shared.db):immutable_record(shared.db,a.TABLE,receipt['authority'])
        f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=old.sha(source),
            budget=a.PREP,now_ms=ctl.now(),temp_peak_bytes=4*f.GIB)
        exclusive_json(root/'authority.json',receipt)
        exclusive_json(root/'action-plan.json',a.plan());exclusive_json(root/'whole-posted-plan.json',a.whole_plan())
        exclusive_json(root/'host-names-preflight.json',names)
        from tools.okx_overnight.f4rewindow_control import bootstrap_contract
        bootstrap_contract(root)
        for name in ('previous-read-manifest.json','read-manifest.json','source-audit.json',
                     'metadata-handoff-1.json','retained-metadata-handoff.json'):
            exclusive_bytes(root/name,old.read(prior/name))
        a.pending(db,now_ms=ctl.now())
        f.require(before==db.execute('SELECT * FROM reservations WHERE token!=? ORDER BY rowid',(a.TOKEN,)).fetchall(),
            'F4FASTPATH_ALL_ORIGINAL_ROWS_UNCHANGED')
        exclusive_json(root/'activation-result.json',dict(status='FOUR_EXACT_HOLDS_NO_GET',
            authority_sha256=receipt['sha256'],source_commit=commit,old_rows_unchanged=True,shared=state))
    signal.alarm(0);print(json.dumps(dict(status='FOUR_EXACT_HOLDS_NO_GET',root=str(root))))

if __name__=='__main__':
    import sys
    if sys.argv[1:]==['begin']:begin()
    elif len(sys.argv)==2:
        from tools.okx_overnight import f4rewindow_control as actions
        f.require(a.selected() and sys.argv[1] in a.plan()['actions'],'F4FASTPATH_EXACT_OFFLINE_ACTION')
        actions.run(sys.argv[1])
    else:raise ValueError('F4FASTPATH_EXACT_ACTION')
