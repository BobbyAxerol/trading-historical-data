"""Approved F4 production packet: original-ledger authority and coordinator.

All preparation and later gates share one fixed inclusive clock and original
accounting. No import action, cap reset, market retry or synthetic commissioning.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time

from tools.okx_overnight import f_finish_activation as activation
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_amendment as amendment
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight import f4r_context

REPO=activation.REPO
ROOT=activation.RUN/'f4-production-completion-20261118-v1'
DOC='OKX_F4_PRODUCTION_COMPLETION_AMENDMENT_PROPOSAL_20261118.md'
MANIFEST='1e1f71b932231335e4942bddb6c95373d3771d9ec2d0f2ce3b4132d57350bec9'
TOKEN=hashlib.sha256(b'F4-PRODUCTION-20261118-SOURCE-PREP-ONCE').hexdigest()
WHOLE_CAPS=finite.costs(cpu_millis=316000000,read_bytes=5891621388288,
    output_bytes=304942678016,requests=4000,response_bytes=16*finite.GIB)
OLD=activation.RUN/'f4-completion-integration-20261118-v1'
MIB=1024**2
CONTEXT=f4r_context.context()
if CONTEXT:
    ROOT,MANIFEST,TOKEN=CONTEXT['root'],CONTEXT['manifest'],CONTEXT['token']
    WHOLE_CAPS=dict(WHOLE_CAPS,requests=4500)
    if CONTEXT['name'] in f4r_context.M5_CONTEXTS:
        from tools.okx_overnight.f4complete_m5_authority import WHOLE_READ_CAP
        WHOLE_CAPS=dict(WHOLE_CAPS,read_bytes=WHOLE_READ_CAP)
    if CONTEXT['name'] in f4r_context.NOW_CONTEXTS:
        WHOLE_READ_CAP=f4r_context.authority_module(CONTEXT['name']).WHOLE_READ_CAP
        WHOLE_CAPS=dict(WHOLE_CAPS,read_bytes=WHOLE_READ_CAP)
    if CONTEXT['name'] in f4r_context.PIN_CONTEXTS:
        WHOLE_CAPS=dict(WHOLE_CAPS,cpu_millis=320000000)
    if CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
        WHOLE_CAPS=dict(f4r_context.authority_module(CONTEXT['name']).WHOLE_CAPS)
    if CONTEXT['name'] in f4r_context.OFFLINE_CONTEXTS:
        WHOLE_CAPS=dict(f4r_context.authority_module(CONTEXT['name']).WHOLE_CAPS)


def sha(raw):return hashlib.sha256(raw).hexdigest()


def read(path,maximum=4*MIB):
    return activation.read(Path(path),maximum)


def document(path):return json.loads(read(path))


def command(argv,timeout=20):return subprocess.check_output(argv,timeout=timeout)


def begin():
    """One append-only amendment + source PREP, not market/worker admission."""
    resource.setrlimit(resource.RLIMIT_CPU,(20,25))
    finite.require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==REPO,
        'F4_PRODUCTION_BOBBY_PHYSICAL_REPO')
    finite.require(os.environ.get('PRIMUS_HMD_F4_PRODUCTION_20261118_APPROVED')=='approved',
        'F4_PRODUCTION_EXPLICIT_APPROVED_PACKET')
    finite.require(amendment.FIRST<=time.time()<amendment.DEADLINE-180 and not ROOT.exists(),
        'F4_PRODUCTION_ONE_FIXED_PREP_CLOCK')
    raw=read(REPO/DOC)
    finite.require(sha(raw)==amendment.PROPOSAL_SHA256
        and command(['git','show','40ba473:'+DOC])==raw,
        'F4_PRODUCTION_IMMUTABLE_APPROVED_CARD')
    head=command(['git','rev-parse','HEAD']).decode().strip()
    for name in ('tools/okx_overnight/f_finish_budget.py',
            'tools/okx_overnight/f_finish_f4_amendment.py',
            'tools/okx_overnight/f4_production18.py'):
        finite.require(command(['git','show',head+':'+name])==read(REPO/name),
            'F4_PRODUCTION_AMENDMENT_SOURCE_COMMITTED')
    source=sha(read(REPO/'tools/okx_overnight/f_finish_f4_amendment.py'))
    host=activation.host()
    finite.require(sha(read(activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==MANIFEST,
        'F4_PRODUCTION_NO_EXTERNAL_MANIFEST_AUTOFOLLOW')
    old=document(OLD/'authority.json');closed=document(OLD/'completion.json')
    finite.require(closed['status']=='BLOCKED_REMAINING_COST_AND_ONGOING_SOURCE_NOT_QUALIFIED',
        'F4_PRODUCTION_OLD_PREP_RETAINED_TERMINAL')
    db=sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None)
    try:
        binding=old['binding'];before=finite.status(db,binding=binding,now_ms=int(time.time()*1000))
        finite.require(before['pending']==0 and before['stop_reason'] is None
            and before['new_worker_starts']['F4']==0,'F4_PRODUCTION_NO_PENDING_OR_CONSUMED_MARKET_START')
        whole={key:old['whole_amended_before'][key]+before['charged'][key]
            -old['original_ledger_before']['charged'][key] for key in WHOLE_CAPS}
        finite.require(all(whole[k]+amendment.PREP[k]<=WHOLE_CAPS[k] for k in whole),
            'F4_PRODUCTION_ALL_OLD_WHOLE_F_COSTS_INCLUDED')
        ROOT.mkdir(mode=0o700)
        intent=dict(schema='F4_PRODUCTION_APPROVED_PREPARATION_V1',
            owner_approval=amendment.OWNER_APPROVAL,proposal_sha256=sha(raw),
            first_preparation_epoch=amendment.FIRST,deadline_epoch=amendment.DEADLINE,
            binding=binding,token=TOKEN,budget=amendment.PREP,source_commit=head,
            amendment_source_sha256=source,original_ledger_before=before,
            whole_amended_before=whole,whole_caps=WHOLE_CAPS,manifest_sha256=MANIFEST,
            actual_host=host,market_worker_starts=0,provider_requests=0,
            old_costs_reset=False,updater_commissioned=False)
        exclusive_json(ROOT/'authority-intent.json',intent)
        added=amendment.install(db,binding=binding,source_sha256=source,
            proposal_raw=raw,now_ms=int(time.time()*1000))
        exclusive_json(ROOT/'amendment.json',added)
        finite.reserve(db,binding=binding,token=TOKEN,stage='F4',kind='PREP',
            source_sha=source,budget=amendment.PREP,now_ms=int(time.time()*1000),
            temp_peak_bytes=512*MIB)
        exclusive_json(ROOT/'authority.json',intent)
        after=finite.status(db,binding=binding,now_ms=int(time.time()*1000))
        exclusive_json(ROOT/'ledger-after-prep.json',after)
    finally:db.close()
    print(json.dumps(dict(status='F4_APPROVED_AMENDMENT_AND_ORIGINAL_PREP_RESERVED',
        first_preparation_epoch=amendment.FIRST,deadline_epoch=amendment.DEADLINE,
        cumulative_stage_caps=after['effective_stage_caps']['F4'],
        prep=amendment.PREP,market_starts=after['new_worker_starts']['F4'],
        market_started=False,updater_commissioned=False),sort_keys=True))
    return 0


def authority():
    if CONTEXT:
        recovery=f4r_context.authority_module(CONTEXT['name'])
        with sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
            value,pin=recovery.authority(db)
            if CONTEXT['name'] in f4r_context.COMPLETE_CONTEXTS:
                recovery.pending(db,now_ms=int(time.time()*1000))
            finite.require(time.time()<recovery.DEADLINE-180,'F4R_FIXED_PACKET_END')
            row=db.execute('SELECT state,stage,kind,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
            finite.require(row is not None and tuple(row[:3])==('PENDING','F4','PREP')
                and json.loads(row[3])==(recovery.parent.PREP if CONTEXT['name']==f4r_context.COMPLETE_M3_NAME
                    else recovery.ORIGINAL_PREP if CONTEXT['name']==f4r_context.REENTRY_NAME
                    else recovery.PREP),'F4R_SAME_ORIGINAL_PENDING_PREP')
            # CPU witnesses may be sparse append-only records. Resolve their
            # original binding through the existing exact receipt validator;
            # do not invent a field or rewrite an immutable authority record.
            binding=(recovery.runtime_binding(db,dict(authority=value,sha256=pin))
                if CONTEXT['name'] in f4r_context.CPU_CONTEXTS else value['binding'])
            state=finite.status(db,binding=binding,now_ms=int(time.time()*1000))
        prior=document(activation.RUN/'f4-production-completion-20261118-v1/authority.json')
        return dict(prior,first_preparation_epoch=recovery.FIRST,deadline_epoch=recovery.DEADLINE,
            token=TOKEN,budget=recovery.PREP,f4r_authority_sha256=pin),state
    value=document(ROOT/'authority.json')
    finite.require(value['first_preparation_epoch']==amendment.FIRST
        and value['deadline_epoch']==amendment.DEADLINE and time.time()<amendment.DEADLINE-180
        and value['token']==TOKEN and value['budget']==amendment.PREP,
        'F4_PRODUCTION_FIXED_APPROVED_AUTHORITY')
    with sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        from tools.okx_overnight import f4_production19_pair as pair
        if pair.present(db):
            pair.pending(db,now_ms=int(time.time()*1000))
            state=finite.status(db,binding=value['binding'],now_ms=int(time.time()*1000))
            finite.require(state['stop_reason'] is None,'F4_PAIR700_ORIGINAL_STOP_RETAINED')
            return value,state
        from tools.okx_overnight import f4_production18_recovery as recovery
        if recovery.present(db):
            recovery.pending(db,now_ms=int(time.time()*1000))
            state=finite.status(db,binding=value['binding'],now_ms=int(time.time()*1000))
            finite.require(state['stop_reason'] is None,'F4_RECOVERY_ORIGINAL_STOP_RETAINED')
            return value,state
        row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
        state=finite.status(db,binding=value['binding'],now_ms=int(time.time()*1000))
    finite.require(row is not None and row[:3]==('F4','PREP','PENDING')
        and json.loads(row[3])==amendment.PREP and state['stop_reason'] is None,
        'F4_PRODUCTION_SAME_ORIGINAL_PENDING_PREP')
    return value,state


if __name__=='__main__':
    finite.require(sys.argv[1:]==['begin'],'F4_PRODUCTION_EXPLICIT_MODE')
    sys.exit(begin())
