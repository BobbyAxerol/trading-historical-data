"""One approved clock-successor PREP, never replay or rewrite failed PREPs."""
import hashlib
import json
import os
import resource
import signal
import subprocess
from tools.okx_overnight import f4clock_authority as a,f4commission_control as ctl
from tools.okx_overnight import f4r_context as c,f4r_stop,n04_budget as daily
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

if os.environ.get(c.KEY) in c.RESCHEDULE_CONTEXTS:a=c.authority_module(os.environ[c.KEY])


def retained():
    from tools.okx_overnight.f4pinjoin_control import retained as original
    result={a.parent.OLD_ROOT_NAME+'/'+k:v for k,v in original().items()}
    root=c.CONTROL/a.OLD_ROOT_NAME
    paths=('failed-preparation-closeout.json','authority.json',
        'native-90-2g/config.json','native-90-2g/result.json',
        'native-90-2g/inspect.json','native-90-2g/launch.json')
    for name in paths:result[a.OLD_ROOT_NAME+'/'+name]=ctl.sha(ctl.read(root/name,1024**2))
    a.finite.require(result[a.OLD_ROOT_NAME+'/failed-preparation-closeout.json']==a.CLOSEOUT
        and len(list(root.glob('native-*-*g/native-start-intent.json')))==1
        and not list(root.glob('full-density-*/*/intent.json')),
        'F4CLOCK_KEEP_NATIVE90_FAILURE_AND_UNUSED91')
    return result


def corrective_ready(root):
    """One different candidate only after an allowlisted source diagnosis.

    The correction record is written by the operator after diagnosis, not
    inferred from a container exit. Clock/resource/data failures cannot qualify.
    """
    f=a.finite;marker=ctl.doc(root/'prep-correction.json')
    f.require(set(marker)=={'reason','old_source_zip_sha256','new_source_commit','old_terminal_sha256'}
        and marker['reason'] in {'fixture','import','path','typed-metadata','report','controller','clock-composition'},
        'F4CLOCK_ONE_SOURCE_ONLY_CORRECTION')
    for key in ('old_source_zip_sha256','old_terminal_sha256'):f.digest(marker[key])
    starts=list(root.glob('native-*-*g/native-start-intent.json'))
    f.require(1<=len(starts)<=2 and all(p.parent.name.startswith(('native-92-','native-93-')) for p in starts),
        'F4CLOCK_NO_REUSED_CORRECTIVE_START')
    for p in starts:
        actual=ctl.doc(p.parent/'inspect.json')
        f.require(not actual['State']['Running'] and actual['State']['Pid']==0
            and not actual['State']['OOMKilled'] and actual['RestartCount']==0
            and actual['State']['ExitCode']!=137,'F4CLOCK_NO_OOM_OR_LIVE_CORRECTION')
    return marker


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4now_day
    from tools.okx_overnight.f4complete_preflight import calendar_fit
    from tools.okx_overnight.f4full_measure import preflight_names
    from tools.okx_overnight.a1_meter import allocation
    enforce(memory_bytes=1024**3);resource.setrlimit(resource.RLIMIT_CPU,(55,60));signal.alarm(180)
    f=a.finite;repo=ctl.activation.REPO;root=c.context()['root']
    f.require(c.context()['name'] in c.CLOCK_INITIAL_CONTEXTS and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_STAGE9_CLOCK_APPROVED')=='approved'
        and not root.exists() and not c.context()['stage'].exists(),
        'F4CLOCK_EXACT_APPROVED_UNUSED_SUCCESSOR_ONLY')
    f.require(ctl.now()+11760000<a.PREP_END*1000,'F4CLOCK_FULL_11760_SECONDS_BEFORE_FIXED_PREP_END')
    card=ctl.read(repo/a.DOC);amend=ctl.read(repo/a.AMEND_DOC)
    name='tools/okx_overnight/f4clock_control.py';source=ctl.read(repo/name)
    f.require(ctl.sha(card)==a.PROPOSAL and ctl.sha(amend)==a.AMEND_SHA
        and subprocess.check_output(['git','show',a.CARD_COMMIT+':'+a.DOC],timeout=15)==card
        and subprocess.check_output(['git','show','HEAD:'+a.AMEND_DOC],timeout=15)==amend
        and subprocess.check_output(['git','show','HEAD:'+name],timeout=15)==source,
        'F4CLOCK_BOTH_CARDS_AND_ACTIVATION_SOURCE_COMMITTED')
    evidence=retained()
    for name in evidence:
        if name.endswith('/inspect.json'):
            previous=ctl.doc(c.CONTROL/name);cid=previous['Id']
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],timeout=15))[0]
            f.require(actual['Id']==cid and not actual['State']['Running'] and actual['State']['Pid']==0
                and not actual['State']['OOMKilled'] and actual['RestartCount']==0
                and actual['State']['Status']==previous['State']['Status']
                and actual['State']['ExitCode']==previous['State']['ExitCode'],
                'F4CLOCK_ACTUAL_PREDECESSORS_TERMINAL_NO_RETRY')
    names=preflight_names();health=a.health();host=ctl.activation.host()
    initial_handoff=None
    if c.context()['name'] in c.RESCHEDULE_CONTEXTS:
        from tools.okx_overnight.f4_daily_audit import initial_evidence,AUDIT_PATH
        from pathlib import Path
        initial_handoff=initial_evidence(ctl.read(ctl.OLD/'read-manifest.json'),
            ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'),
            ctl.read(Path(AUDIT_PATH),65536),now_ms=ctl.now())
        f.require(not (c.CONTROL/'f4-stage9-clock-completion-20261122-v1').exists(),
            'F4RESCHEDULE_UNADMITTED_CLOCK_DIRECTORY_ABSENT')
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        before=f.status(db,binding=a.BINDING,now_ms=ctl.now());used=ctl.whole(before)
        ctl.check_headrooms(before,used)
        state=shared.report(now_ms=ctl.now())
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None
            and state['historical_stop_acknowledged'],'F4CLOCK_KEEP_SHARED_STOP_ACK_ZERO_PENDING')
        from tools.okx_overnight.f4commission_network import retained_links
        retained_links(list(shared.db.execute('SELECT * FROM f4_finite_links ORDER BY token')),require_renewal=False)
        raw=ctl.read(c.CONTROL/a.parent.parent.parent.ROOT_NAME/'remaining-pipeline-price.json')
        f.require(ctl.sha(raw)==a.PRICE,'F4CLOCK_RETAINED_PRICE_NOT_CURRENT_QUALIFICATION')
        prices=json.loads(raw);prices['prep_debit']=dict(a.PREP)
        renewal=daily.costs(cpu_millis=100000,read_bytes=64*1024**2,output_bytes=32*1024**2,
            requests=20,response_bytes=16*1024**2,wall_millis=300000)
        forecast=calendar_fit(prices,now_ms=ctl.now(),charged={k:state['charged'][k]+renewal[k]
            for k in daily.CAPS},prep_wall_millis=max(0,a.PREP_END*1000-ctl.now()),policy=a)
        for old,budget in ((a.parent.OLD_ROOT_NAME,a.parent.OLD_ACTUAL),(a.OLD_ROOT_NAME,a.OLD_ACTUAL)):
            f.require(allocation(c.CONTROL/old)['allocated_bytes']<=budget['output_bytes'],
                'F4CLOCK_RETAINED_OUTPUT_INSIDE_OLD_FULL_DEBITS')
        # Recheck after all admission IO; never reserve against a stale clock.
        f.require(ctl.now()+11760000<a.PREP_END*1000,'F4CLOCK_FULL_PREP_FRESH_BEFORE_RESERVE')
        root.mkdir(mode=0o700)
        exclusive_bytes(root/'approved-card.md',card);exclusive_bytes(root/'approved-clock-amendment.md',amend)
        exclusive_json(root/'host-names-preflight.json',names)
        exclusive_json(root/'activation-intent.json',dict(financial_before=before,whole_before=used,
            shared_before=state,retained=evidence,health=health,host=host,forecast=forecast,
            planning_actual='UNKNOWN_NOT_ZERO_INCLUDED_IN_FULL5000CPU96GiB4GiB_PREP',
            original_first_epoch=a.FIRST,provider_requests=0,initial_read_handoff=initial_handoff))
        receipt=a.install(db,proposal_raw=card,amendment_raw=amend,source_sha256=ctl.sha(source),
            retained_sha256=hashlib.sha256(f.encoded(evidence)).hexdigest(),now_ms=ctl.now())
        exclusive_json(root/'authority.json',receipt)
        f.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=ctl.sha(source),
            budget=a.PREP,now_ms=ctl.now(),temp_peak_bytes=4*f.GIB)
        f4now_day.install(shared.db,receipt)
        exclusive_json(root/'activation-result.json',dict(status='STAGE9_CLOCK_PREP_RESERVED_NO_MARKET',
            financial=f.status(db,binding=a.BINDING,now_ms=ctl.now()),shared=shared.report(now_ms=ctl.now()),
            old_failed_preps_retained=True,old_costs_reset=False))
    signal.alarm(0)
    print(json.dumps(dict(status='STAGE9_CLOCK_PREP_RESERVED_NO_MARKET',root=str(root))))


if __name__=='__main__':begin()
