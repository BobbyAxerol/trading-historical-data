"""Append approved FINISH authority/PREP only; never resume closed RM."""
import json
import os
import resource
import sqlite3
import subprocess

from tools.okx_overnight import f4r_activation as old, f4r_stop, f4finish_authority as finish
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

ROOT=old.activation.RUN/'f4finish-20261119-v1'


def begin():
    resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    finite.require(os.getuid()==os.geteuid()==1000 and os.getcwd()==str(old.activation.REPO)
        and os.environ.get('PRIMUS_HMD_F4FINISH_APPROVED')=='approved','F4FINISH_APPROVED_BOBBY')
    finite.require(not ROOT.exists() and not (old.activation.RUN/'f4-stage-2').exists(),
        'F4FINISH_ONE_PREP_NO_MARKET_GENERATION')
    card=old.read(old.activation.REPO/finish.DOC)
    finite.require(old.sha(card)==finish.PROPOSAL and subprocess.check_output(
        ['git','show',finish.CARD_COMMIT+':'+finish.DOC])==card,'F4FINISH_APPROVED_CARD_IMMUTABLE')
    head=subprocess.check_output(['git','rev-parse','HEAD']).decode().strip()
    for name in ('f4finish_authority','f4finish_activation'):
        path='tools/okx_overnight/'+name+'.py'
        finite.require(subprocess.check_output(['git','show',head+':'+path])==old.read(old.activation.REPO/path),
            'F4FINISH_COMMITTED_BEFORE_ACCOUNTING')
    terminal=old.read(old.activation.RUN/'f4rm-20261119-v1/completion.json')
    finite.require(old.sha(terminal)==finish.COMPLETION,'F4FINISH_EXACT_CLOSED_RM')
    completed=json.loads(terminal)
    finite.require(completed['status']=='F4RM_SOURCE_QUALIFIED_NOT_COMMISSIONED_RETAINED_COST_STOP'
        and completed['provider_requests']==0 and not completed['market_generation_created'],
        'F4FINISH_RETAIN_PREDECESSOR_NOT_RENEW')
    host=old.activation.host()
    current=old.read(old.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    finite.require(old.sha(current)==finish.MANIFEST,'F4FINISH_EXACT_PIN_NO_LATEST')
    actual=subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=primus-hmd-okx-f4r-stage2-','--format','{{json .}}'],timeout=20)
    finite.require(not actual.strip(),'F4FINISH_ACTUAL_NO_STAGE2_CONTAINER')
    shared=daily.read_status(old.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=old.now_ms())
    finite.require(shared['pending_reservations']==0 and shared['stop_reason'] is None
        and shared['historical_stop_acknowledged'],'F4FINISH_NO_PENDING_SHARED_WORK')
    with sqlite3.connect((old.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        before=finite.status(db,binding=finish.BINDING,now_ms=old.now_ms())
        prior=json.loads(old.read(old.OLD_ROOT/'authority.json'))
        from tools.okx_overnight.f4_production18 import WHOLE_CAPS
        whole={k:prior['whole_amended_before'][k]+before['charged'][k]
            -prior['original_ledger_before']['charged'][k] for k in WHOLE_CAPS}
        stage=before['per_stage']['F4'];cap=before['effective_stage_caps']['F4']
        finite.require(before['pending']==0 and before['stop_reason'] is None
            and before['new_worker_starts']['F4']==1
            and all(whole[k]+finish.NEW[k]<=limit for k,limit in WHOLE_CAPS.items())
            and all(before['charged'][k]+finish.NEW[k]<=limit for k,limit in finite.CAPS.items())
            and all(stage[k]+finish.NEW[k]<=limit for k,limit in zip(
                ('cpu_millis','read_bytes','output_bytes'),cap)),
            'F4FINISH_ALL_ORIGINAL_WHOLE_HEADROOM')
        # finite.reserve independently enforces the unchanged stage/finite caps.
        ROOT.mkdir(mode=0o700)
        exclusive_bytes(ROOT/'approved-card.md',card);exclusive_bytes(ROOT/'read-manifest.json',current)
        exclusive_bytes(ROOT/'manifest-bridge.json',old.read(old.ROOT/'manifest-bridge.json'))
        exclusive_json(ROOT/'authority-intent.json',dict(source_commit=head,owner_approval=finish.OWNER,
            proposal_sha256=finish.PROPOSAL,parent_completion_sha256=finish.COMPLETION,
            finite_before=before,shared_before=shared,host=host,whole_before=whole,
            prior_work_floor_included=finite.costs(cpu_millis=100000,read_bytes=128*old.MIB,
                output_bytes=16*old.MIB),old_costs_reset=False))
        result=finish.install(db,proposal_raw=card,source_sha256=old.sha(old.read(
            old.activation.REPO/'tools/okx_overnight/f4finish_authority.py')),now_ms=old.now_ms())
        exclusive_json(ROOT/'authority.json',result)
        finite.reserve(db,binding=finish.BINDING,token=finish.TOKEN,stage='F4',kind='PREP',
            source_sha=result['authority']['source_sha256'],budget=finish.PREP,now_ms=old.now_ms(),
            temp_peak_bytes=512*old.MIB)
        exclusive_json(ROOT/'finite-after-prep.json',finite.status(db,binding=finish.BINDING,now_ms=old.now_ms()))
    print(json.dumps(dict(status='F4FINISH_APPROVED_PREP_RESERVED_NOT_MARKET',root=str(ROOT),
        provider_requests=0,deadline_epoch=finish.DEADLINE,old_costs_reset=False)))


if __name__=='__main__':begin()
