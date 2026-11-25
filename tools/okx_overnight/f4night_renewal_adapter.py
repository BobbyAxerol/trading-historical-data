"""Host-only renewal adapter: original body, one proof dependency replaced.

No change to request list, Ledger, Wire, quotas, source proof or failure policy.
"""
from tools.okx_overnight.f4fit_renewal import *


def run():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    from tools.okx_overnight.f4_production18_control import qualified_source
    from tools.okx_overnight.f4full_measure import require_pair
    from tools.okx_overnight.f4night_create_recovery import require_pass
    enforce(memory_bytes=1024**3)
    if c.context()['name'] in c.SINGLE_CONTEXTS:
        from tools.okx_overnight.f4single_chain import limit
        limit(100)
    else:resource.setrlimit(resource.RLIMIT_CPU,(95,100))
    assert ((c.context()['name'] in c.COMMISSION_CONTEXTS
        and os.environ.get('PRIMUS_HMD_F4_COMMISSIONING_APPROVED')=='approved')
        or (c.context()['name']==c.FIT_NAME
        and os.environ.get('PRIMUS_HMD_F4_FIT_ACCOUNTING_APPROVED')=='approved'))
    assert time.time()<c.context()['prep_end']-180
    cfg=candidate_config();raw=ctl.read(ctl.activation.REPO/CONFIG)
    assert json.loads(raw)==cfg
    from tools.okx_overnight.f4gap_control import git
    assert git('show','HEAD:'+CONFIG)==raw
    native=qualified_source();require_pair(dict(source_zip_sha256=native['source_zip_sha256'],
        native_profiles=dict(finite=str(c.context()['root']/c.context()['native_pair'][0]),
            ongoing=str(c.context()['root']/c.context()['native_pair'][1]))))
    require_pass(cfg['source_zip_sha256'])
    original=authenticate_probe(now_ms=ctl.now(),revalidate_before_capture=True)
    if c.context()['name'] in c.SUCCESSOR_CONTEXTS:
        # Exact old evidence is retained; this successor is conditional on
        # the UNCHANGED freshness gate, not a discretionary extra20GET.
        if c.context()['name'] in c.CLOSEOUT_CONTEXTS:
            from tools.okx_overnight import f4reschedule_authority as historical
            old_root=historical.parent.OLD_ROOT_NAME
        else:old_root=(a.parent.OLD_ROOT_NAME if c.context()['name'] in c.CLOCK_CONTEXTS else a.OLD_ROOT_NAME)
        old=ctl.doc(c.CONTROL/old_root/'renewal/source-proof.json')
        assert ctl.now()-120000-old['common_watermark_end_ms']>1800000
    folder=ctl.ROOT/'renewal';assert not folder.exists();folder.mkdir(mode=0o700)
    (folder/'wire').mkdir(mode=0o700);exclusive_bytes(folder/'config.json',raw)
    end=min(time.time()+300,c.context()['prep_end']-60)
    signal.signal(signal.SIGALRM,lambda *_:(_ for _ in ()).throw(TimeoutError('F4FIT_RENEWAL_WALL')))
    signal.alarm(max(1,int(end-time.time())))
    def guard(response_bound=0):
        assert time.time()<end
        assert ctl.sha(ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST
        assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024<1024**3
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        a.pending(db,now_ms=ctl.now())
        row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()
        assert row==(0,0)
        before=shared.report(now_ms=ctl.now())
        if c.context()['name'] in c.COMMISSION_CONTEXTS:
            assert before['pending_reservations']==0
            ctl.reserve_renewal_shared_work(shared)
            before=shared.report(now_ms=ctl.now())
        assert before['pending_reservations']==1
        exclusive_json(folder/'intent.json',dict(config_sha256=ctl.sha(raw),started_ms=ctl.now(),
            finite_token=a.TOKEN,old_proof_sha256=cfg['original60_proof_sha256'],automatic_retry=False))
        scope=ctl.doc(ctl.OLD/'probe-config.json')['scope_sha256']
        meter=Ledger(shared,db,activation=a.BINDING,token=a.TOKEN,scope=scope,now_ms=ctl.now())
        def growth():
            return before['growth_highwater_bytes']+sum(v.stat().st_blocks*512 for v in folder.rglob('*') if v.is_file())
        wire=Wire(ledger=meter,root=folder/'wire',cycle=ctl.sha(raw),clock_ms=ctl.now,guard=guard,growth=growth)
        records=[]
        for number,item in enumerate(items(),1):
            latest=shared.db.execute('SELECT last_get_ms FROM meta').fetchone()[0]
            delay=max(0,((latest or 0)+1011-ctl.now())/1000)
            if delay:time.sleep(delay)
            guard();result=wire.get(item['path'],item['params']);record=p.inspect(item,result)
            records.append(record);exclusive_json(folder/('observation-'+str(number)+'.json'),record)
        value=proof(records,now_ms=ctl.now(),original=original)
        exclusive_json(folder/'source-proof.json',value)
        row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()
        assert row[0]==20 and 0<row[1]<=a.PREP['response_bytes']
        exclusive_json(folder/'completion.json',dict(status='ONE_RENEWAL_PASS_NOT_COMMISSIONING',
            requests=row[0],response_bytes=row[1],source_proof_sha256=ctl.sha(encoded(value)),
            original60_preserved=True,market_started=False))
    signal.alarm(0)
    print(json.dumps(dict(status='ONE_RENEWAL_PASS_NOT_COMMISSIONING',requests=row[0],response_bytes=row[1],
        start_ms=value['bootstrap_start_ms'],end_ms=value['bootstrap_end_ms'])))
