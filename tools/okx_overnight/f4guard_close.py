"""Terminal offline closeout: full new PREP debit, no market successor."""
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import time
from tools.okx_overnight import f4guard_authority as a,f4guard_control as ctl
from tools.okx_overnight import f4fit_control as io,f_finish_budget as finite,f4r_context as c
from tools.okx_overnight.authority import exclusive_json
if os.environ.get(c.KEY) in c.OFFLINE_CONTEXTS:a=c.authority_module(os.environ[c.KEY])


def close():
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=finite.GIB);resource.setrlimit(resource.RLIMIT_CPU,(59,60));signal.alarm(180)
    assert os.getuid()==os.geteuid()==1000 and c.context()['name'] in c.OFFLINE_CONTEXTS
    root=ctl.ROOT;assert not (root/'completion.json').exists()
    assert io.sha(io.read(io.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST
    from tools.okx_overnight.a1_meter import allocation
    sizes=allocation(root)
    assert sizes['output_bytes']+8*1024**2<=a.PREP['output_bytes'] and sizes['temp_bytes']<=finite.GIB
    if c.context()['name'] in (c.COST_NAME,*c.UNION_CONTEXTS):
        assert sizes['output_bytes']+sizes['temp_bytes']+8*1024**2<=a.PREP['output_bytes']
    starts=list(root.glob('native-*-*g/native-start-intent.json'))
    matches=list(root.glob('full-density-*/*/intent.json'))
    assert len(starts)<=a.expected()['max_native_starts'] and len(matches)<=2
    terminals=[];failures=[]
    stop=root/'pre-native-stop.json'
    if stop.exists():
        stopped=io.doc(stop)
        assert stopped['status']=='FAILED_PRE_NATIVE' and stopped['provider_requests']==0
        assert not starts and not matches
        failures.append(str(stop))
    for intent in starts:
        base=intent.parent
        result=io.doc(base/'result.json');actual=io.doc(base/'inspect.json')
        live=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',result['container_id']],timeout=15))[0]
        assert actual['Id']==live['Id']==result['container_id'] and not live['State']['Running']
        assert live['State']['Pid']==0 and live['RestartCount']==0
        terminals.append(dict(kind='native',path=str(base),cid=live['Id'],status=result['status']))
        if result['status']!='PASS':failures.append(str(base))
    for intent in matches:
        base=intent.parent;terminal=io.doc(base/'terminal.json')
        created=io.doc(base/'created.json') if (base/'created.json').exists() else None
        if created:
            actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',created['container_id']],timeout=15))[0]
            assert not actual['State']['Running'] and actual['State']['Pid']==0 and actual['RestartCount']==0
        terminals.append(dict(kind='matching',path=str(base),status=terminal['status']))
        if terminal['status']!='PASS':failures.append(str(base))
    passed=not failures and len(matches)==2
    pricing=None;pricing_error=None
    if passed:
        from tools.okx_overnight import f4_production18_control as control,f4full_measure,f4full_pricing
        config=control.qualified_source()
        config=dict(config,manifest_sha256=a.MANIFEST,native_profiles={
            k:str(root/name) for k,name in zip(('finite','ongoing'),c.context()['native_pair'])})
        f4full_measure.require_pair(config)
        try:pricing=f4full_pricing.build(config,policy=a)
        except Exception as error:
            pricing_error=dict(type=type(error).__name__,reason=str(error)[:240]);passed=False
        if pricing:exclusive_json(root/'remaining-pipeline-price.json',pricing)
    with io.original_db() as db:
        a.pending(db,now_ms=io.now());before=finite.status(db,binding=a.BINDING,now_ms=io.now())
        old=io.doc(root/'activation-intent.json')['finite_before']['charged']
        expected={k:old[k]+a.PREP[k]+getattr(a,'RETRO',finite.costs())[k] for k in old}
        assert before['charged']==expected and before['pending']==1
        shared=io.activation.RUN/'f4-shared/ledger.sqlite'
        import sqlite3
        with sqlite3.connect(shared.as_uri()+'?mode=ro',uri=True) as sdb:
            assert sdb.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]==0
            assert sdb.execute('SELECT count(*) FROM reservations WHERE started_ms>=?',(a.FIRST*1000,)).fetchone()[0]==0
        outcome='PASS' if passed else 'FAILED' if failures or pricing_error else 'BLOCKED'
        fault=None if passed else ('SQLITE_GUARD_OFFLINE_STOP_RETAINED_NO_MARKET'
            if os.environ.get(c.KEY)==c.SQLITE_NAME else 'MATCHING_NAME_OFFLINE_STOP_RETAINED_NO_MARKET'
            if os.environ.get(c.KEY)==c.NAME_NAME else 'ACK_SNAPSHOT_OFFLINE_STOP_RETAINED_NO_MARKET'
            if os.environ.get(c.KEY)==c.ACK_NAME else 'GUARD_PATH_OFFLINE_STOP_RETAINED_NO_MARKET')
        headroom={k:before['caps'][k]-before['charged'][k] for k in old}
        pipeline=None
        if pricing:
            required={k:pricing['finite_price'][k]+pricing['finalization'][k]+
                sum(v['transaction'][k] for v in pricing['modes'].values()) for k in old}
            pipeline=dict(required_new_market=required,original_finite_headroom=headroom,
                shortage={k:max(0,required[k]-headroom[k]) for k in old},
                mode_prices=pricing['modes'],market_authorized=False,
                source_freshness_not_renewed=True,margin_2x_preserved=True)
        exclusive_json(root/'closeout-intent.json',dict(outcome=outcome,fault=fault,terminals=terminals,
            failures=failures,pricing_error=pricing_error,pipeline=pipeline,full_debit=a.PREP,
            actual_provider_requests=0,actual_response_bytes=0,sizes=sizes,finite_before=before,
            manifest_sha256=a.MANIFEST,verified_ms=io.now(),old_costs_reset=False))
        finite.settle(db,binding=a.BINDING,token=a.TOKEN,actual=a.PREP,outcome=outcome,
            fault=fault,now_ms=io.now(),temp_peak_bytes=finite.GIB)
        after=finite.status(db,binding=a.BINDING,now_ms=io.now())
        assert after['charged']==expected and after['pending']==0
        disk={str(p):dict(free_bytes=os.statvfs(p).f_bavail*os.statvfs(p).f_frsize,
            free_inodes=os.statvfs(p).f_favail) for p in (Path('/'),io.activation.PHYSICAL)}
        result=dict(status='PASS_OFFLINE_ONLY_NOT_COMMISSIONED' if passed else 'STOP_RETAINED_NO_RETRY',
            finite=after,pipeline=pipeline,pricing_error=pricing_error,allocated=sizes,disk=disk,
            outcome=outcome,manifest_sha256=a.MANIFEST,provider_requests=0,market_starts=0,
            publication=False,updater_installed=False,raw_deleted=False,deadline_epoch=a.DEADLINE)
        exclusive_json(root/'completion.json',result)
    print(json.dumps(dict(status=result['status'],pending=after['pending'],pipeline=pipeline,
        pricing_error=pricing_error,allocated=sizes,provider_requests=0)))


if __name__=='__main__':close()
