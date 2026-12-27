"""Metered recovery bootstrap; no worker or provider start at import/begin."""
import hashlib
import json
import os
import resource
import signal
import subprocess
from tools.okx_overnight import f4prep_closeout as a, f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.authority import exclusive_json,exclusive_bytes

MIB,GIB=1024**2,1024**3


def action(cpu,read,output,wall):
    return dict(cpu_millis=cpu*1000,read_bytes=read,output_bytes=output,wall_seconds=wall)


# Each action is charged at its FULL posted upper even when it finishes early.
# Planning covers source inspection/edits/generated fixtures before bootstrap.
# No counters are reconstructed from output sizes or cache/device IO.
ACTIONS={
    'planning':action(300,2*GIB,64*MIB,1800),
    'bootstrap':action(60,512*MIB,16*MIB,180),
    'freeze98':action(60,256*MIB,16*MIB,180),
    'native98':action(315,5*GIB//2,128*MIB,660),
    'freeze99':action(60,256*MIB,16*MIB,180),
    'native99':action(315,5*GIB//2,128*MIB,660),
    'finite':action(630,16*GIB+64*MIB,392*MIB,1830),
    'ongoing':action(930,24*GIB+64*MIB,392*MIB,2430),
    'create':action(10,32*MIB,2*MIB,60),
    'renewal_config':action(60,512*MIB,16*MIB,180),
    'renewal':action(100,64*MIB,32*MIB,300),
    'whole_fit_prepare':action(60,2*GIB,64*MIB,180),
    'source_config_closeout':action(600,4*GIB,256*MIB,1800),
}


def plan_totals(actions=ACTIONS):
    f.require(type(actions) is dict and bool(actions),'F4CLOSEOUT_POSTED_ACTIONS_REQUIRED')
    total={k:0 for k in ('cpu_millis','read_bytes','output_bytes')}
    for value in actions.values():
        f.require(set(value)==set(total)|{'wall_seconds'}
            and all(type(v) is int and v>0 for v in value.values()),'F4CLOSEOUT_EXACT_ACTION_UPPER')
        for key in total:total[key]+=value[key]
    f.require(all(total[k]<=a.PREP[k] for k in total),'F4CLOSEOUT_ALL_ACTION_UPPERS_FIT_NEW_PREP')
    return total


def retained():
    """Hash only retained qualification/terminal metadata, never market payload."""
    from tools.okx_overnight import f4commission_control as ctl,f4hold_join as hold
    root=c.CONTROL/a.OLD_ROOT_NAME
    facts={a.OLD_ROOT_NAME+'/'+k:v for k,v in hold.retained(root).items()}
    paths=['authority.json','hold-join-qualification.json','activation-intent.json']
    for number,memory in ((92,2),(94,2),(96,2),(97,1)):
        for filename in ('config.json','result.json','inspect.json','launch.json','native-start-intent.json','source.zip'):
            paths.append('native-%d-%dg/%s'%(number,memory,filename))
    for filename in ('intent.json','terminal.json','result.json','created.json','inspect.json'):
        paths.append('full-density-clock-corrected/finite/'+filename)
    for name in paths:facts[a.OLD_ROOT_NAME+'/'+name]=ctl.sha(ctl.read(root/name,8*MIB))
    starts=list(root.glob('native-*-*g/native-start-intent.json'))
    f.require({v.parent.name for v in starts}=={'native-92-2g','native-94-2g','native-96-2g','native-97-1g'},
        'F4CLOSEOUT_FOUR_OLD_NATIVE_STARTS_ONLY')
    f.require(len(list(root.glob('full-density-*/*/intent.json')))==1
        and not list(root.glob('precreate*/create.json')),'F4CLOSEOUT_ONE_OLD_FINITE_NO_OTHER_START')
    return facts


def begin():
    from tools.okx_overnight import f4commission_control as ctl, f4r_stop, n04_budget as daily
    from tools.okx_overnight import f4full_measure
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.a1_meter import allocation
    profile=enforce(memory_bytes=GIB)
    resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(180)
    f.require(a.selected() and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_PREP_CLOSEOUT_APPROVED')=='approved',
        'F4CLOSEOUT_EXACT_OWNER_APPROVAL')
    root=c.context()['root'];repo=ctl.activation.REPO
    f.require(not root.exists() and not c.context()['stage'].exists()
        and ctl.now()+a.remaining(0)*1000<a.PREP_END*1000,'F4CLOSEOUT_FRESH_UNUSED_ROOT_AND_CLOCK')
    total=plan_totals();card=ctl.read(repo/a.DOC)
    name='tools/okx_overnight/f4prep_closeout_control.py';source=ctl.read(repo/name)
    commit=subprocess.check_output(['git','rev-parse','HEAD'],timeout=15).decode().strip()
    f.require(ctl.sha(card)==a.PROPOSAL
        and subprocess.check_output(['git','show',a.CARD_COMMIT+':'+a.DOC],timeout=15)==card
        and subprocess.check_output(['git','show',commit+':'+name],timeout=15)==source,
        'F4CLOSEOUT_EXACT_CARD_AND_COMMITTED_IMPLEMENTATION')
    facts=retained();old=c.CONTROL/a.OLD_ROOT_NAME;terminals=[]
    inspections=[old/('native-%d-%dg/inspect.json'%(n,m)) for n,m in ((92,2),(94,2),(96,2),(97,1))]
    inspections.append(old/'full-density-clock-corrected/finite/inspect.json')
    for path in inspections:
        previous=ctl.doc(path);cid=previous['Id']
        observed=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
        f.require(observed['Id']==cid and observed['State']['Status']=='exited'
            and observed['State']['Pid']==observed['State']['ExitCode']==0
            and not observed['State']['OOMKilled'] and observed['RestartCount']==0,
            'F4CLOSEOUT_ALL_OLD_CONTAINERS_ACTUALLY_TERMINAL')
        terminals.append(dict(id=cid,exit_code=0,pid=0,oom=False,restarts=0))
    f.require(ctl.sha(ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))
        ==a.MANIFEST,'F4CLOSEOUT_UNCHANGED_MANIFEST_PIN')
    health=a.health();host=ctl.activation.host();names=f4full_measure.preflight_names()
    f.require(allocation(old)['allocated_bytes']<=a.OLD_ACTUAL['output_bytes'],
        'F4CLOSEOUT_OLD_PHYSICAL_OUTPUT_INSIDE_FULL_OLD_DEBIT')
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        prior=shared.report(now_ms=ctl.now())
        f.require(prior['pending_reservations']==0 and prior['stop_reason'] is None
            and prior['historical_stop_acknowledged'],'F4CLOSEOUT_SHARED_QUIESCENT_KEEP_ACK')
        from tools.okx_overnight import f4now_day
        f4now_day.authenticated(shared.db)
        from tools.okx_overnight.f4commission_network import retained_links
        retained_links(list(shared.db.execute('SELECT * FROM f4_finite_links ORDER BY token')),require_renewal=False)
        f.require(ctl.now()+a.remaining(0)*1000<a.PREP_END*1000,
            'F4CLOSEOUT_FRESH_FULL_REMAINING_CLOCK')
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card)
        exclusive_json(root/'action-plan.json',dict(actions=ACTIONS,full_upper_total=total,
            planning_debit_basis='FULL_300CPU_2GIB_64MIB_CONSERVATIVE_NOT_ZERO',
            no_missing_counter_refund=True,original_first_epoch=a.FIRST,
            prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE))
        exclusive_json(root/'host-names-preflight.json',names)
        exclusive_json(root/'activation-intent.json',dict(health=health,host=host,profile=profile,
            retained=facts,actual_terminals=terminals,shared_before=prior,provider_requests=0))
        receipt=a.install(db,proposal_raw=card,source_commit=commit,source_sha256=ctl.sha(source),
            retained_sha256=ctl.sha(f.encoded(facts)),now_ms=ctl.now())
        exclusive_json(root/'authority.json',receipt)
        a.recover(db,source_sha256=ctl.sha(source),now_ms=ctl.now())
        after=shared.report(now_ms=ctl.now())
        f.require(after['charged']==prior['charged'] and after['pending_reservations']==0
            and after['growth_highwater_bytes']==prior['growth_highwater_bytes'],
            'F4CLOSEOUT_NO_NEW_SHARED_GRANT_OR_FAKE_OFFLINE_WORK')
        exclusive_json(root/'activation-result.json',dict(status='METERED_PREP_RESERVED_NO_MARKET',
            finite=f.status(db,binding=a.BINDING,now_ms=ctl.now()),shared=after,
            full_old_prep_retained=True,plan_upper_total=total))
    signal.alarm(0)
    print(json.dumps(dict(status='METERED_PREP_RESERVED_NO_MARKET',root=str(root),plan_upper_total=total)))


if __name__=='__main__':begin()
