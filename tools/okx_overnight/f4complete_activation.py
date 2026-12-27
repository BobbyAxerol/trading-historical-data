"""Activate only the exact approved COMPLETE successor, no market start."""
import json
import os
import resource
import sqlite3
import subprocess

from tools.okx_overnight import f4r_activation as old,f4r_stop
from tools.okx_overnight import f4complete_authority as a,f4complete_preflight as preflight
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

ROOT=old.activation.RUN/'f4complete-20261119-v1'


def begin():
    resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    finite.require(os.getuid()==os.geteuid()==1000 and os.getcwd()==str(old.activation.REPO)
        and os.environ.get('PRIMUS_HMD_F4COMPLETE_APPROVED')=='approved','F4COMPLETE_APPROVED_BOBBY')
    finite.require(not ROOT.exists() and not (old.activation.RUN/'f4-stage-2').exists(),
        'F4COMPLETE_UNUSED_ROOT_AND_MARKET_GENERATION')
    raw=old.read(old.activation.REPO/a.DOC)
    finite.require(old.sha(raw)==a.PROPOSAL and subprocess.check_output(
        ['git','show',a.CARD_COMMIT+':'+a.DOC])==raw,'F4COMPLETE_EXACT_APPROVED_CARD')
    head=subprocess.check_output(['git','rev-parse','HEAD']).decode().strip()
    for name in ('f4complete_authority','f4complete_activation','f4complete_preflight','f_finish_budget','f4r_context'):
        path='tools/okx_overnight/'+name+'.py'
        finite.require(subprocess.check_output(['git','show',head+':'+path])==old.read(old.activation.REPO/path),
            'F4COMPLETE_COMMITTED_BEFORE_ACCOUNTING')
    terminal=old.read(old.activation.RUN/'f4finish-20261119-v1/completion.json')
    finite.require(old.sha(terminal)==a.COMPLETION,'F4COMPLETE_EXACT_RETAINED_FINISH')
    completed=json.loads(terminal)
    finite.require(completed['status']=='F4FINISH_PREMARKET_KNOWN_CAP_STOP_NOT_COMMISSIONED'
        and completed['provider_requests']==0 and not completed['market_generation_created'],
        'F4COMPLETE_NO_PREDECESSOR_MARKET_RETRY')
    host=old.activation.host()
    manifest=old.read(old.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json')
    finite.require(old.sha(manifest)==a.MANIFEST,'F4COMPLETE_EXACT_READ_PIN_NO_REPIN')
    actual=subprocess.check_output(['sudo','-n','docker','ps','-a','--no-trunc',
        '--filter','name=primus-hmd-okx-f4r-stage2-','--format','{{json .}}'],timeout=20)
    finite.require(not actual.strip(),'F4COMPLETE_ACTUAL_NO_STAGE2_CONTAINER')
    shared=daily.read_status(old.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=old.now_ms())
    screened=preflight.forecast(now_ms=old.now_ms(),shared=shared)
    with sqlite3.connect((old.activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        before=finite.status(db,binding=a.BINDING,now_ms=old.now_ms())
        prior=json.loads(old.read(old.OLD_ROOT/'authority.json'))
        from tools.okx_overnight.f4_production18 import WHOLE_CAPS
        whole={k:prior['whole_amended_before'][k]+before['charged'][k]
            -prior['original_ledger_before']['charged'][k] for k in WHOLE_CAPS}
        preflight.headrooms(before,whole,whole_caps=WHOLE_CAPS)
        finite.require(a.FIRST*1000<=old.now_ms()<(a.PREP_END-180)*1000,
            'F4COMPLETE_ORIGINAL_INCLUSIVE_PREP_CLOCK')
        ROOT.mkdir(mode=0o700)
        exclusive_bytes(ROOT/'approved-card.md',raw);exclusive_bytes(ROOT/'read-manifest.json',manifest)
        exclusive_bytes(ROOT/'manifest-bridge.json',old.read(old.ROOT/'manifest-bridge.json'))
        exclusive_json(ROOT/'preflight.json',screened)
        exclusive_json(ROOT/'authority-intent.json',dict(source_commit=head,owner_approval=a.OWNER,
            proposal_sha256=a.PROPOSAL,parent_completion_sha256=a.COMPLETION,finite_before=before,
            shared_before=shared,whole_before=whole,host=host,old_costs_reset=False,
            first_epoch=a.FIRST,prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE))
        result=a.install(db,proposal_raw=raw,source_sha256=old.sha(old.read(
            old.activation.REPO/'tools/okx_overnight/f4complete_authority.py')),
            preflight_sha256=old.sha(old.read(ROOT/'preflight.json')),now_ms=old.now_ms())
        exclusive_json(ROOT/'authority.json',result)
        finite.reserve(db,binding=a.BINDING,token=a.TOKEN,stage='F4',kind='PREP',
            source_sha=result['authority']['source_sha256'],budget=a.PREP,
            now_ms=old.now_ms(),temp_peak_bytes=512*old.MIB)
        exclusive_json(ROOT/'finite-after-prep.json',finite.status(db,binding=a.BINDING,now_ms=old.now_ms()))
    print(json.dumps(dict(status='F4COMPLETE_APPROVED_PREP_RESERVED_NOT_MARKET',
        root=str(ROOT),provider_requests=0,old_costs_reset=False)))


if __name__=='__main__':begin()
