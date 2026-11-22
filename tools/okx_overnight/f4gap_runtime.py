"""Join the ONE original source probe before freezing/admitting bootstrap.

No writes, GET, reserve/start, repin, installation or automatic clock refresh.
If development/qualification consumes freshness, stop instead of guessing a
new local-clock range or silently spending another source-probe invocation.
"""
import hashlib
import json
import sqlite3

from collectors.okx.client import decode_envelope
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f4gap_authority as a, f4gap_probe as probe
from tools.okx_overnight import f_finish_activation as activation, f4r_stop


def checked_proof(proof,records,*,now_ms,require_fresh=True):
    require(type(proof) is dict and type(records) is list and len(records)==60,
        'F4GAP_ALL_ORIGINAL_SOURCE_OBSERVATIONS_REQUIRED')
    require(encoded(probe.source_proof(records,now_ms=proof['observed_ms']))==encoded(proof)
        and not proof['faults'], 'F4GAP_EXACT_ORIGINAL_COMPLETE_SOURCE_PROOF')
    end=proof['common_watermark_end_ms']
    require(type(require_fresh) is bool and type(now_ms) is int and proof['observed_ms']<=now_ms
        and (not require_fresh or now_ms-120000-end<=1800000),
        'F4GAP_SOURCE_PROOF_STALE_NO_CLOCK_RESET_OR_IMPLICIT_REPROBE')
    return proof


def authenticate_probe(*,now_ms,guard=lambda:None,charge=lambda *args:None,revalidate_before_capture=False):
    root=activation.RUN/a.ROOT_NAME
    def read(path,cap):
        guard();raw=activation.read(path,cap);charge('read_bytes',len(raw));return raw
    def doc(path,cap=131072):return json.loads(read(path,cap))
    with sqlite3.connect((activation.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        from tools.okx_overnight import f4r_context as c
        if c.context() and c.context()['name'] in c.COMMISSION_CONTEXTS:
            from tools.okx_overnight import f4commission_authority
            f4commission_authority.authority(db)
            authority,_=a.authority(db)
        elif c.context() and c.context()['name']==c.FIT_NAME:
            from tools.okx_overnight import f4fit_authority
            f4fit_authority.pending(db,now_ms=now_ms)
            authority,_=a.authority(db)
        else:authority,_=a.pending(db,now_ms=now_ms)
        financial=db.execute('SELECT state,gets,response FROM reservations WHERE token=?',(a.PROBE_TOKEN,)).fetchone()
    cfg=doc(root/'probe-config.json');plan=probe.validate_plan(cfg['probe_plan'])
    require(hashlib.sha256(read(root/'probe-source.zip',6*1024**2)).hexdigest()
        ==authority['source_sha256']==cfg['source_zip_sha256'], 'F4GAP_IMMUTABLE_PROBE_SOURCE')
    records=[];response_bytes=0
    with sqlite3.connect((activation.RUN/'f4-shared/ledger.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        db.row_factory=sqlite3.Row
        for number,item in enumerate(plan['requests'],1):
            observed=doc(root/'probe'/('observation-'+str(number)+'.json'))
            token=observed['wire_token'];a.finite.digest(token)
            folder=root/'probe/wire'/token
            request=doc(folder/'request.json');receipt=doc(folder/'received.json')
            raw=read(folder/'response.bin',probe.MAX_RESPONSE);response_bytes+=len(raw)
            require(request['token']==token and (request['path'],request['params'])==(item['path'],item['params'])
                and receipt['request_sha256']==hashlib.sha256(encoded(request)).hexdigest()
                and receipt['response_sha256']==hashlib.sha256(raw).hexdigest()
                and receipt['bytes']==len(raw) and receipt['http_status']==200,
                'F4GAP_ORIGINAL_FSYNCED_REQUEST_RESPONSE_CLOCK_HASH')
            row=db.execute('SELECT state,actual FROM reservations WHERE id=?',(token,)).fetchone()
            require(row is not None and row['state']=='SETTLED'
                and json.loads(row['actual'])['requests']==1
                and json.loads(row['actual'])['response_bytes']==len(raw),
                'F4GAP_ORIGINAL_SHARED_NETWORK_DEBITS_NOT_SUPPLIED_SUCCESS')
            result=dict(rows=decode_envelope(raw),raw=raw,receipt=receipt,token=token)
            require(encoded(probe.inspect(item,result))==encoded(observed),
                'F4GAP_ORIGINAL_NATIVE_SOURCE_RENORMALIZED_WITHOUT_GET')
            records.append(observed)
    require(financial==('PASS',60,response_bytes),'F4GAP_EXACT_ORIGINAL_FINITE_GETS_AND_BYTES')
    proof=doc(root/'probe/source-proof.json')
    require(type(revalidate_before_capture) is bool,'F4GAP_EXPLICIT_TRANSACTION_REVALIDATION_POLICY')
    return checked_proof(proof,records,now_ms=now_ms,require_fresh=not revalidate_before_capture)


def prepare_shared():
    """Append the approved commissioning-day authority, not a new ledger/day."""
    import os,time,resource
    from tools.okx_overnight import f4r_context as c, f4now_day, n04_budget as daily
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.authority import exclusive_json
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(29,30))
    require(c.context()['name'] in c.GAP_CONTEXTS and os.getuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_SOURCE_GAP_APPROVED')=='approved'
        and a.FIRST<=time.time()<a.PREP_END-180,'F4GAP_APPROVED_SHARED_PREP_ONLY')
    root=activation.RUN/a.ROOT_NAME
    receipt=json.loads(activation.read(root/'authority.json',16384))
    a.validate(receipt['authority'])
    with daily.DailyLedger(activation.RUN/'f4-shared/ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=int(time.time()*1000)) as shared:
        before=shared.report(now_ms=int(time.time()*1000))
        require(before['pending_reservations']==0 and before['stop_reason'] is None,
            'F4GAP_SAME_CLEAN_SHARED_LEDGER_NO_RESET')
        if f4now_day.exists(shared.db,f4now_day.TABLE):
            existing=f4now_day.authenticated(shared.db)
            require(existing['authority']==receipt['authority']
                and existing['finite_authority_sha256']==receipt['sha256']
                and (root/'shared-authority.json').is_file()
                and not (root/'shared-prep-reservation.json').exists(),
                'F4GAP_EXACT_PARTIAL_AUTHORITY_APPEND_ONLY_NO_USED_PREP_RETRY')
        else:f4now_day.install(shared.db,receipt)
        after=shared.report(now_ms=int(time.time()*1000))
        require(after['charged']==before['charged'] and after['growth_highwater_bytes']==before['growth_highwater_bytes'],
            'F4GAP_SHARED_APPEND_NO_OLD_DEBIT_OR_GROWTH_RESET')
        if not (root/'shared-authority.json').exists():
            exclusive_json(root/'shared-authority.json',dict(status='APPENDED_SAME_LEDGER_NO_MARKET_START',
                before=before,after=after,provider_requests=0))
        # The same PREP covers planning/tests already performed and all still
        # admitted qualification. Charge its FULL financial envelope in the
        # real UTC day as well; small observed CPU is not a refund or free IO.
        limits=daily.costs(**a.PREP,wall_millis=(a.PREP_END-a.FIRST)*1000)
        lease=shared.reserve(kind='work',cycle=hashlib.sha256(b'F4-SOURCE-GAP-PREP-20261121').hexdigest(),
            item=hashlib.sha256(b'WHOLE-PREP-INCLUSIVE-NO-MARKET').hexdigest(),
            limits=limits,now_ms=int(time.time()*1000))
        exclusive_json(root/'shared-prep-reservation.json',dict(lease=lease,
            inclusive_start_epoch=a.FIRST,late_accounting_of_prior_preparation=True,
            original_finite_prep_token=a.TOKEN,market_worker_starts=0))
    print(json.dumps(dict(status='SOURCE_GAP_SHARED_AUTHORITY_APPENDED_NO_MARKET_START',provider_requests=0)))


def settle_shared_preparation(shared):
    """Full PREP debit once, only immediately before original market admission."""
    import time
    from tools.okx_overnight import n04_budget as daily
    from tools.okx_overnight.authority import exclusive_json
    root=activation.RUN/a.ROOT_NAME
    value=json.loads(activation.read(root/'shared-prep-reservation.json',16384))
    require(value['original_finite_prep_token']==a.TOKEN
        and time.time()<a.PREP_END,'F4GAP_SAME_INCLUSIVE_PREP_NO_CLOCK_RESET')
    lease=value['lease'];row=shared.db.execute('SELECT * FROM reservations WHERE id=?',
        (lease['token'],)).fetchone()
    require(row is not None and row['state']=='PENDING'
        and row['kind']=='work' and json.loads(row['reserved'])==lease['limits'],
        'F4GAP_ORIGINAL_SHARED_PREP_PENDING_NO_DOUBLE_SETTLEMENT')
    actual=daily.costs(**a.PREP,wall_millis=int((time.time()-a.FIRST)*1000))
    state=shared.report(now_ms=int(time.time()*1000))
    result=shared.settle(lease['token'],actual=actual,
        growth_bytes=state['growth_highwater_bytes'],now_ms=int(time.time()*1000))
    exclusive_json(root/'shared-prep-settlement.json',dict(result=result,actual=actual,
        conservative_full_envelope=True,original_finite_prep_token=a.TOKEN))
