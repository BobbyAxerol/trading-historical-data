"""Exact historical links and actual network debit; no provider/start grant.

Non-network installed cost is prepaid in the ONE stage9 WORKER. A separate
zero-nonnetwork accounting hold retains only its410GET/512MiB network reserve
after that worker settles actual finite traffic, then settles from the three
root-verified natural observations. Never edit a settled row or call a cap
measured traffic. No new worker, request, source, budget or reset is granted.
"""
import hashlib
import json
from tools.okx_overnight import f4commission_authority as a,f_finish_budget as f
from tools.okx_overnight import f4r_context as c
import os
if os.environ.get(c.KEY) in c.SUCCESSOR_CONTEXTS:a=c.authority_module(os.environ[c.KEY])

LEGACY_TOKENS={
    '5339074d5e51702cd4b2b8277bbd91f74754ea9727372bd30096a1e07f254693',
    '80769b9cbb195c36bb36ee2df5033d9e9e090fb7fce57418a58db69c51fa10c1',
    '924213d42a531e9ee1bf9b3f8e238634d6ee450d4b5cdd2c7c9db0d40fb08cef',
    'a473420c6a714e573107a16f4268e7c9b5666362868a5ec34ac2561b864dace8'}


def retained_links(rows,*,require_renewal):
    old=[tuple(r[k] for k in ('token','finite_token','before_gets','state','response_before','response_bytes'))
        for r in rows if r['finite_token'] in LEGACY_TOKENS]
    f.require(len(old)==91 and hashlib.sha256(f.encoded(sorted(old))).hexdigest()==a.LEGACY_LINK_SHA,
        'F4COMMISSION_ALL_91_OLD_LINK_BYTES_UNCHANGED_NOT_REPLAYED')
    retained_tokens=set(LEGACY_TOKENS)
    if os.environ.get(c.KEY) in c.SUCCESSOR_CONTEXTS:
        if os.environ.get(c.KEY) in c.CLOSEOUT_CONTEXTS:
            from tools.okx_overnight import f4reschedule_authority
            original=f4reschedule_authority.parent.parent
        else:original=(a.parent.parent if os.environ.get(c.KEY) in c.CLOCK_CONTEXTS else a.parent)
        prior=[tuple(r[k] for k in ('token','finite_token','before_gets','state','response_before','response_bytes'))
            for r in rows if r['finite_token']==original.TOKEN]
        f.require(len(prior)==20 and sum(r[-1] for r in prior)==99464
            and hashlib.sha256(f.encoded(sorted(prior))).hexdigest()==
                '91dbb4c5e5c3a6a58e64cd3b006c73f71c89c3d117e18cb872a51e14a43420bb',
            'F4PINJOIN_ALL_TWENTY_OLD_RENEWAL_LINKS_IMMUTABLE')
        retained_tokens.add(original.TOKEN)
    if os.environ.get(c.KEY) in c.WINDOW_CONTEXTS:
        # The consumed night renewal remains a separate immutable link set.
        prior=[tuple(r[k] for k in ('token','finite_token','before_gets','state','response_before','response_bytes'))
            for r in rows if r['finite_token']==a.parent.TOKEN]
        f.require(len(prior)==20 and sum(r[-1] for r in prior)==99325
            and hashlib.sha256(f.encoded(sorted(prior))).hexdigest()==
                'fb56ee9915eb332d3cb008760b47580aad06ab3cacda75386995330142db60c5',
            'F4WINDOW_CONSUMED_NIGHT_RENEWAL_LINKS_UNCHANGED')
        retained_tokens.add(a.parent.TOKEN)
    if os.environ.get(c.KEY) in c.UTC_CONTEXTS:
        # Three consumed PREP renewals survive the new sixth hold unchanged.
        # Their exact link sets are ancestry, not current network authority.
        for token,total,pin in (
                ('0a57333c12912b3aac5d5e5d8ff266a86cb185ec762d9065b54e34d3ab4d994f',99325,
                 'fb56ee9915eb332d3cb008760b47580aad06ab3cacda75386995330142db60c5'),
                ('da35448f2eb7669aaaef52b0d4ef4054a80763d269ed03b585727eddbd979d61',99425,
                 'f138524eebe41a401a7e7abf1380c207a28d2dc19d25c8d443223a899184cf65'),
                ('0e2a4c36541cd14cbd20c14c5757c7dc12f7e72caa6b7c47ce16807ba6396b53',99432,
                 'a6683b0cfe9b9f7bd412950114645600a62c521bf95a9ff63c52aac8f6970f92')):
            prior=[tuple(r[k] for k in ('token','finite_token','before_gets','state','response_before','response_bytes'))
                for r in rows if r['finite_token']==token]
            f.require(len(prior)==20 and sum(r[-1] for r in prior)==total
                and hashlib.sha256(f.encoded(sorted(prior))).hexdigest()==pin,
                'F4UTC_ALL_THREE_CONSUMED_LINK_SETS_IMMUTABLE')
            retained_tokens.add(token)
    renewed=[r for r in rows if r['finite_token']==a.TOKEN]
    f.require((not renewed and not require_renewal) or (len(renewed)==20
        and sorted(r['before_gets'] for r in renewed)==list(range(20))
        and all(r['state']=='RESPONSE_DEBITED' and type(r['response_bytes']) is int
            and r['response_bytes']>0 for r in renewed)
        and sum(r['response_bytes'] for r in renewed)<=a.PREP['response_bytes']),
        'F4COMMISSION_EXACT_ONE_SETTLED_RENEWAL_LINK_SET')
    return retained_tokens|{a.TOKEN}


def closed_actual(reserved,gets,response):
    value=f.costs(**reserved)
    f.require(type(gets) is int and type(response) is int and 0<=gets<=value['requests']
        and 0<=response<=value['response_bytes'],'F4COMMISSION_ACTUAL_NETWORK_NOT_CAP_AS_USAGE')
    return dict(value,requests=gets,response_bytes=response)


def pending_observations(db,*,source_sha,required=False):
    row=db.execute('SELECT stage,kind,state,source_sha,reserved,actual,gets,response FROM reservations WHERE token=?',(a.OBS_TOKEN,)).fetchone()
    if row is None:
        f.require(not required,'F4COMMISSION_INSTALLED_NETWORK_RESERVE_REQUIRED')
        return False
    a.authority(db)
    f.require((row[0],row[1],row[3])==('F4','PROBE',source_sha)
        and json.loads(row[4])==a.OBS_NETWORK,'F4COMMISSION_EXACT_ACCOUNTING_HOLD_NOT_PROVIDER_AUTHORITY')
    if row[2]=='PASS':
        f.require(not required and row[5] is not None and row[6:]==(0,0),
            'F4COMMISSION_SETTLED_OBSERVATIONS_NOT_REOPENED')
        actual=json.loads(row[5])
        f.require(f.costs(**actual)==actual and all(0<=actual[k]<=a.OBS_NETWORK[k] for k in actual),
            'F4COMMISSION_SETTLED_INSTALLED_ACTUAL_NETWORK_ONLY')
        return False
    f.require(row[2]=='PENDING' and row[5] is None and row[6:]==(0,0),
        'F4COMMISSION_UNSPENT_ACCOUNTING_HOLD_ONLY')
    return True


def reserve_observations(db,*,source_sha,now_ms):
    a.authority(db)
    row=db.execute('SELECT state,gets,response,actual FROM reservations WHERE token=?',(a.WORKER_TOKEN,)).fetchone()
    f.require(row is not None and row[0]=='PASS' and json.loads(row[3])['requests']==row[1]
        and json.loads(row[3])['response_bytes']==row[2],
        'F4COMMISSION_FINITE_TRAFFIC_SETTLED_ACTUAL_BEFORE_INSTALLED_HOLD')
    f.reserve(db,binding=a.BINDING,token=a.OBS_TOKEN,stage='F4',kind='PROBE',
        source_sha=source_sha,budget=a.OBS_NETWORK,now_ms=now_ms)


def settle_observations(shared,seen,cfg,*,now_ms):
    import sqlite3
    from tools.okx_overnight import f4r_context as c
    from tools.okx_overnight.authority import exclusive_json
    f.require(set(seen)=={'venue','eth-rest','eth-archive'},'F4COMMISSION_THREE_VERIFIED_NATURAL_OBSERVATIONS')
    totals=f.costs();cycles=set()
    for mode,value in seen.items():
        report=value['report'];cycle=report['cycle'];f.digest(cycle)
        f.require(value['mode']==mode and value['scheduled_execution_observed'] is True
            and report['source_zip_sha256']==cfg['source_zip_sha256'] and cycle not in cycles,
            'F4COMMISSION_DISTINCT_SAME_SOURCE_ACTUAL_OBSERVATIONS')
        cycles.add(cycle)
        work=shared.execute("SELECT state,actual FROM reservations WHERE kind='work' AND cycle=?",(cycle,)).fetchall()
        f.require(len(work)==1 and work[0]['state']=='SETTLED' and work[0]['actual'] is not None,
            'F4COMMISSION_NATURAL_WORK_TERMINAL_AND_SETTLED')
        rows=shared.execute("SELECT id,state,actual FROM reservations WHERE kind='get' AND cycle=?",(cycle,)).fetchall()
        for row in rows:
            f.require(row['state']=='SETTLED' and row['actual'] is not None
                and not shared.execute('SELECT 1 FROM f4_finite_links WHERE token=?',(row['id'],)).fetchone(),
                'F4COMMISSION_NO_PENDING_OR_DOUBLE_CHARGED_FINITE_NETWORK')
            actual=json.loads(row['actual'])
            f.require(actual['requests']==1,'F4COMMISSION_ACTUAL_INSTALLED_GET')
            for k in ('requests','response_bytes'):totals[k]+=actual[k]
    f.require(all(totals[k]<=a.OBS_NETWORK[k] for k in totals),'F4COMMISSION_INSTALLED_NETWORK_COMPONENT_CAP')
    with sqlite3.connect((c.CONTROL/'budget.sqlite').as_uri()+'?mode=rw',uri=True,isolation_level=None) as db:
        pending_observations(db,source_sha=cfg['source_zip_sha256'],required=True)
        f.settle(db,binding=a.BINDING,token=a.OBS_TOKEN,actual=totals,outcome='PASS',now_ms=now_ms)
        exclusive_json(c.context()['root']/'installed-network-settlement.json',dict(actual=totals,
            token=a.OBS_TOKEN,cycles=sorted(cycles),nonnetwork_prepaid_in_stage9=True,
            no_provider_authority=True,finite=f.status(db,binding=a.BINDING,now_ms=now_ms)))
