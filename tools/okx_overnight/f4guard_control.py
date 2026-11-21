"""One offline PREP: original accounting, no shared work/network authority."""
import json
import os
import resource
import subprocess
import time
from tools.okx_overnight import f4guard_authority as a, f4fit_control as ctl
from tools.okx_overnight import f_finish_budget as finite, f4fit_failure
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight import f4r_context as context
if os.environ.get(context.KEY) in (context.ACK_NAME,context.NAME_NAME,context.SQLITE_NAME,context.VERIFIED_NAME):
    a=context.authority_module(os.environ[context.KEY])

ROOT=ctl.activation.RUN/a.ROOT_NAME


def begin():
    from tools.okx_overnight.f4_host_profile import enforce
    profile=enforce();resource.setrlimit(resource.RLIMIT_CPU,(55,60))
    assert os.getuid()==os.geteuid()==1000
    assert os.environ.get('PRIMUS_HMD_F4_GUARD_OFFLINE_APPROVED')=='approved'
    limit=(a.DEADLINE-5560 if os.environ.get(context.KEY) in (context.NAME_NAME,context.SQLITE_NAME,context.VERIFIED_NAME) else
        1795252800 if os.environ.get(context.KEY)==context.ACK_NAME else 1795251600)
    assert a.FIRST<=time.time()<min(limit,a.DEADLINE-180) and not ROOT.exists()
    card=ctl.read(ctl.activation.REPO/a.DOC);assert ctl.sha(card)==a.PROPOSAL
    assert subprocess.check_output(['git','show',a.CARD_COMMIT+':'+a.DOC],timeout=15)==card
    source=ctl.read(ctl.activation.REPO/'tools/okx_overnight/f4guard_control.py')
    assert subprocess.check_output(['git','show','HEAD:tools/okx_overnight/f4guard_control.py'],timeout=15)==source
    host=ctl.activation.host()
    units={u:f4fit_failure.show(u) for u in (f4fit_failure.UNIT,f4fit_failure.HOST_UNIT)}
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',f4fit_failure.CID],timeout=15))[0]
    terminal=f4fit_failure.terminal(actual)
    if os.environ.get(context.KEY) in (context.ACK_NAME,context.NAME_NAME,context.SQLITE_NAME,context.VERIFIED_NAME):
        oldroot=ctl.activation.RUN/a.parent.ROOT_NAME
        closed=ctl.read(oldroot/'completion.json');assert ctl.sha(closed)==a.CLOSEOUT
        old=json.loads(closed);assert old['finite']['pending']==0 and old['outcome']=='FAILED'
        for item in ctl.doc(oldroot/'closeout-intent.json')['terminals']:
            if item.get('cid'):
                state=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',item['cid']],timeout=15))[0]
                assert not state['State']['Running'] and state['State']['Pid']==0 and state['RestartCount']==0
        for created in oldroot.glob('full-density-*/*/created.json'):
            matched=ctl.doc(created)['container_id']
            state=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',matched],timeout=15))[0]
            assert not state['State']['Running'] and state['State']['Pid']==0 and state['RestartCount']==0
    else:
        closed=ctl.read(ctl.ROOT/'failure-closeout.json');assert ctl.sha(closed)==a.CLOSEOUT
    if os.environ.get(context.KEY)==context.VERIFIED_NAME:
        fixroot=ctl.activation.RUN/'f4-sqlite-source-repair-20261121-v1'
        fixed=ctl.read(fixroot/'completion.json')
        assert ctl.sha(fixed)=='bec24fdb4811646696006d31bb298997058cf6b685418a808ba6dd8a3031b26d'
        fixed=json.loads(fixed)
        assert fixed['finite']['pending']==0 and fixed['status']=='SOURCE_ONLY_PASS_NOT_NATIVE_OR_MATCHING'
    manifest=ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    assert ctl.sha(manifest)==a.MANIFEST
    from tools.okx_overnight.f_finish_f2m_monitor import snapshot
    health=snapshot(ctl.activation.RUNTIME/'state/monitoring/discord_monitor.json')
    assert health['healthy'],'F4GUARD_CURRENT_MONITOR_NOT_HEALTHY'
    with ctl.original_db() as db:
        before=finite.status(db,binding=a.BINDING,now_ms=ctl.now());a.predecessor(db)
        assert before['pending']==0 and before['stop_reason'] is None
        original=ctl.doc(ctl.activation.RUN/'f4-production-completion-20261118-v1/authority.json')
        whole={k:original['whole_amended_before'][k]+before['charged'][k]-
            original['original_ledger_before']['charged'][k] for k in a.WHOLE_CAPS}
        assert all(whole[k]+a.PREP[k]<=a.WHOLE_CAPS[k] for k in whole)
        ROOT.mkdir(mode=0o700)
        exclusive_bytes(ROOT/'approved-card.md',card)
        exclusive_json(ROOT/'activation-intent.json',dict(profile=profile,host=host,units=units,
            predecessor_terminal=terminal,finite_before=before,whole_before=whole,health=health,
            planning_start_epoch=a.FIRST,source_sha256=ctl.sha(source),provider_requests=0,market_started=False))
        receipt=a.install(db,proposal_raw=card,source_sha256=ctl.sha(source),now_ms=ctl.now())
        exclusive_json(ROOT/'authority.json',receipt)
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',source_sha=ctl.sha(source),
            budget=a.PREP,now_ms=ctl.now(),temp_peak_bytes=finite.GIB)
        exclusive_json(ROOT/'activation-result.json',finite.status(db,binding=a.BINDING,now_ms=ctl.now()))
    print(json.dumps(dict(status='OFFLINE_PREP_RESERVED_NO_MARKET',root=str(ROOT))))


if __name__=='__main__':
    import sys
    assert sys.argv[1:]==['begin'];begin()
