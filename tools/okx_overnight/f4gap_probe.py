"""Frozen, bounded native source proof. No canonical data or launch on import."""
from dataclasses import asdict
import hashlib

from collectors.okx.venue_bars import Instrument, METRIC_ROUTES, RATIO_FIELDS, require
from collectors.okx.venue_journal import Request, encoded
from collectors.okx.venue_native_rest import CORE5
from tools.okx_overnight import f4gap_authority as a, f_finish_budget as finite
from tools.okx_overnight.f_finish_f4_meter import CommissionLedger
from tools.okx_overnight.n04_wire import JsonWire

STEP=300000
KINDS=('open_interest',*RATIO_FIELDS)
OLD_START=1794558900000  #13Nov08:35UTC; exact failed stage7 interval.
OLD_END=1794588900000
MAX_RESPONSE=128*1024


def plan(frozen_ms):
    require(type(frozen_ms) is int and a.FIRST*1000<=frozen_ms<(a.PREP_END-900)*1000,
        'F4GAP_PROBE_FIXED_CLOCK')
    end=(frozen_ms-120000)//STEP*STEP;start=end-72*STEP
    items=[]
    for variant in ('latest','old','boundary'):
        for base in CORE5:
            inst=Instrument(base+'-USDT-SWAP','SWAP',base,'USDT')
            for kind in KINDS:
                params=dict(instId=inst.inst_id,period='5m',limit='100')
                if variant=='old':params['end']=str(OLD_END-1)
                if variant=='boundary':params.update(begin=str(start-1),end=str(end-1))
                items.append(dict(variant=variant,kind=kind,instrument=asdict(inst),
                    path=METRIC_ROUTES[kind],params=params))
    return dict(schema='HMD_F4_SOURCE_GAP_PROBE_PLAN_V1',frozen_ms=frozen_ms,
        eligible_end_ms=end,boundary_start_ms=start,old_start_ms=OLD_START,old_end_ms=OLD_END,
        max_requests=64,requests=items,consumer_released=False)


def validate_plan(value):
    require(type(value) is dict and encoded(value)==encoded(plan(value.get('frozen_ms'))),
        'F4GAP_EXACT_PRECOMMITTED_SIXTY_QUERIES_NO_ADAPTIVE_CHERRY_PICK')
    return value


def inspect(item,result):
    """Reuse exact native normalizers. Empty is unresolved, never EOF/zero."""
    rows=result['rows'];observed=result['receipt']['observed_at_ms']
    require(type(rows) is list and len(rows)<=100,'F4GAP_NATIVE_PAGE_ROW_CAP')
    request=Request(item['kind'],item['instrument'],0,max(1,observed))
    source=hashlib.sha256(result['raw']).hexdigest();stamps=[]
    for original in rows:
        row=request.normalize(original,observed_ms=observed,source_sha256=source)
        require(type(row) is dict,'F4GAP_NATIVE_NORMALIZER_NO_SUBSTITUTE')
        stamps.append(row['time'])
    require(len(stamps)==len(set(stamps)) and stamps==sorted(stamps,reverse=True),
        'F4GAP_NATIVE_DESCENDING_UNIQUE_TIMESTAMP_GRID')
    return dict(variant=item['variant'],kind=item['kind'],inst_id=item['instrument']['inst_id'],
        rows=len(rows),timestamps_ms=stamps,source_sha256=source,wire_token=result['token'],
        observed_ms=observed,min_ms=min(stamps) if stamps else None,
        max_ms=max(stamps) if stamps else None,
        source_disposition='SOURCE_ROWS_OBSERVED' if stamps else 'SOURCE_EMPTY_UNRESOLVED',
        eof=False,coverage_accepted=False)


def source_proof(records,*,now_ms):
    require(type(records) is list and len(records)==60,'F4GAP_ALL_FROZEN_QUERIES_ACCOUNTED')
    keys=[(r['variant'],r['inst_id'],r['kind']) for r in records]
    expected={(v,b+'-USDT-SWAP',k) for v in ('latest','old','boundary') for b in CORE5 for k in KINDS}
    require(len(set(keys))==60 and set(keys)==expected,'F4GAP_NO_DROPPED_NATIVE_STREAM')
    latest=[r for r in records if r['variant']=='latest']
    return latest_source_proof(latest,now_ms=now_ms,old_empty=[dict(inst_id=r['inst_id'],kind=r['kind'])
        for r in records if r['variant']=='old' and not r['rows']])


def latest_source_proof(latest,*,now_ms,old_empty):
    expected={(b+'-USDT-SWAP',k) for b in CORE5 for k in KINDS}
    require(type(latest) is list and len(latest)==20 and all(r['variant']=='latest' for r in latest)
        and len({(r['inst_id'],r['kind']) for r in latest})==20
        and {(r['inst_id'],r['kind']) for r in latest}==expected,'F4GAP_EXACT_TWENTY_LATEST_STREAMS')
    faults=[]
    for r in latest:
        if not r['timestamps_ms']:faults.append(dict(inst_id=r['inst_id'],kind=r['kind'],reason='RECENT_SOURCE_EMPTY_UNRESOLVED'))
    eligible=(now_ms-120000)//STEP*STEP
    common=min((r['max_ms']+STEP for r in latest if r['max_ms'] is not None),default=0)
    end=min(eligible,common);start=end-72*STEP
    if common<=0 or eligible-common>1800000:faults.append(dict(reason='SOURCE_COMMON_WATERMARK_STALE_OR_ABSENT'))
    wanted=set(range(start,end,STEP))
    for r in latest:
        missing=wanted-set(r['timestamps_ms'])
        if missing:faults.append(dict(inst_id=r['inst_id'],kind=r['kind'],reason='RECENT_GRID_INCOMPLETE',missing=len(missing)))
    return dict(schema='HMD_F4_SOURCE_GAP_PROBE_PROOF_V1',
        status='SOURCE_PROOF_ONLY_NOT_COMMISSIONING' if not faults else 'STOP_RECENT_SOURCE_PROOF_INCOMPLETE',
        faults=faults,observed_ms=now_ms,common_watermark_end_ms=common,
        bootstrap_start_ms=start,bootstrap_end_ms=end,closed_bar_lag_ms=120000,
        old_source_empty_streams=old_empty,
        source_history_complete=False,consumer_released=False,updater_commissioned=False,
        rows_are_source_proof_not_canonical=True)


class ProbeLedger(CommissionLedger):
    def _finite(self,now_ms):
        body,_=a.authority(self.fdb)
        require(self.token==a.PROBE_TOKEN and self.activation==a.BINDING,
            'F4GAP_PROBE_EXACT_FINITE_AUTHORITY_TOKEN')
        finite._meta(self.fdb,self.activation,now_ms)
        row=self.fdb.execute('SELECT stage,kind,state,gets,response,reserved,source_sha '
            'FROM reservations WHERE token=?',(self.token,)).fetchone()
        require(row is not None and tuple(row[:3])==('F4','PROBE','PENDING')
            and __import__('json').loads(row[5])==a.PROBE and row[6]==body['source_sha256'],
            'F4GAP_ACTUAL_SINGLE_PROBE_RESERVATION_REQUIRED')
        return dict(gets=row[3],response=row[4],limits=a.PROBE)


class ProbeWire(JsonWire):
    def __init__(self,*,probe_plan,**kwargs):
        self.plan=validate_plan(probe_plan)
        super().__init__(**kwargs)

    def _validate(self,path,params):
        require(type(path) is str and type(params) is dict
            and any(path==r['path'] and type(params)==type(r['params'])
                and encoded(params)==encoded(r['params']) for r in self.plan['requests']),
            'F4GAP_ONLY_EXACT_FROZEN_PUBLIC_CORE5_FOUR_METRICS_QUERIES')

    def _max_response(self,path,params):return MAX_RESPONSE
