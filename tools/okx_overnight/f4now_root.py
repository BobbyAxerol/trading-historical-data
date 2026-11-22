"""FINISH-NOW root-only pre-Work deferrals and real observation closeout.

No alternate ledger, Work reservation, provider IO or authority renewal. Every
caller still enters via the frozen root foreman with actual timer evidence.
"""
import os
import sqlite3
import time
from contextlib import contextmanager
from tools.okx_overnight import f4now_day as day,n04_budget as daily
from tools.okx_overnight import f4_production18_install as root

@contextmanager
def database():
    assert os.getuid()==os.geteuid()==0 and day.selected()
    path=root.STATE/'f4-shared/ledger.sqlite'
    assert path.is_file() and path.resolve()==path
    db=sqlite3.connect(path.as_uri()+'?mode=rw',uri=True,timeout=2,isolation_level=None)
    db.row_factory=sqlite3.Row
    try:
        day.authenticated(db)
        yield db
    finally:db.close()

def state(db,cfg,now):
    from tools.okx_overnight.f_finish_f4_meter import binding,policy
    return daily.status(db,binding=binding(cfg['activation_binding'],cfg['scope_sha256']),
        policy=policy(cfg['scope_sha256']),now_ms=now)

def before(mode,cfg,*,now_ms,other_cycle=False):
    with database() as db:
        value=state(db,cfg,now_ms)
        day.checked_prices(cfg['finish_now_mode_prices'],cfg['work_limits'])
        return day.decision(db,state=value,mode=mode,prices=cfg['finish_now_mode_prices'],
            now_ms=now_ms,other_cycle=other_cycle)

def defer(event,mode,cfg,value,*,root_cost,actual_unit=None):
    """No Work exists; actual measured metadata debit stays inside control160."""
    own=value.get('pre_work_cost',{})
    cost={k:root_cost[k]+own.get(k,0) for k in day.DEFER_CAP}
    # Explicit remaining small write fence, not a fake zero-cost wait.
    cost['cpu_millis']+=100;cost['read_bytes']+=1024**2;cost['output_bytes']+=32768
    result=dict(status='WAITING_PRE_WORK_ADMISSION_NO_WORK_STARTED',mode=mode,
        reason=value['reason'],not_before_ms=value['not_before_ms'],provider_requests=0,
        updater_cycle_complete=False,source_zip_sha256=cfg['source_zip_sha256'],
        actual_unit=actual_unit,metadata_cost=cost,epoch=time.time())
    with database() as db:
        current=state(db,cfg,int(time.time()*1000))
        # Another serialized own cycle may legitimately be active. All other
        # deferrals must prove there is no unowned Work to conceal.
        assert value['reason']=='OTHER_OWN_CYCLE_ACTIVE' or current['pending_reservations']==0
        day.record_deferral(db,key=event.name,value=result,cost=cost)
    root.write_document(event/'result.json',result)

def observe(event,mode,cfg,report):
    value=root.doc(event/'result.json',65536)
    assert value['report']==report and report['source_zip_sha256']==cfg['source_zip_sha256']
    assert root.doc(root.ROOT/'frontier.json',65536)['previous_cycle']==report['cycle']
    with database() as db:
        checked=state(db,cfg,int(time.time()*1000))
        assert checked['pending_reservations']==0 and checked['stop_reason'] is None
        if not day.exists(db,day.DONE) and int(time.time()*1000)<day.a.DEADLINE*1000:
            day.record_observation(db,mode=mode,value=value)

def finish():
    """Restore steady caps without altering a single spent counter or clock."""
    assert os.getuid()==os.geteuid()==0
    cfg,frontier=root.current()
    with database() as db:
        checked=state(db,cfg,int(time.time()*1000));seen=day.observed(db)
        assert set(seen)==set(day.ORDER) and checked['pending_reservations']==0 and not checked['stop_reason']
        assert all(v['report']['source_zip_sha256']==cfg['source_zip_sha256'] for v in seen.values())
        from tools.okx_overnight import f4r_context as context
        if os.environ.get(context.KEY) in context.COMMISSION_CONTEXTS:
            from tools.okx_overnight.f4commission_network import settle_observations
            settle_observations(db,seen,cfg,now_ms=int(time.time()*1000))
        from tools.okx_overnight.f4r_authority import immutable_record
        assert not day.exists(db,day.DONE)
        with day.a.finite.transaction(db):
            immutable_record(db,day.DONE,dict(status='THREE_REAL_MODES_OBSERVED_STEADY_CAPS_RESTORED',
                source_zip_sha256=cfg['source_zip_sha256'],observations=seen,
                frontier=frontier,shared_day_retained=checked,epoch=time.time()))
