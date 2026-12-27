"""Disposable native production-composition fixture; no real market IO.

Uses the actual stage, wire/dual ledgers, original auditors, projection,
public SDK, TailIndex and daily membership. Only transport, clock, admitted
Session construction and the canonical ROOT are synthetic. Never opens host
runtime state, performs HTTP, publishes or claims commissioning evidence.
"""
from contextlib import contextmanager,closing
from copy import deepcopy
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qsl,urlsplit

from collectors.okx.venue_bars import DAY,MINUTE
from collectors.okx.history_ingest import HistoryJournal
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_views import DAILY_PRESETS
from storage_manifest import write_release_manifest
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_cycle as cycle
from tools.okx_overnight import f_finish_f4_meter as meter
from tools.okx_overnight import f_finish_f4_public as public
from tools.okx_overnight import night_n2_release_data as projection
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.n04_budget import DailyLedger
from tests.test_okx_finish_f4_acceptance import fixture,original,CYCLE
from tests.test_okx_venue_reader import VenueReaderTests


@contextmanager
def composed(*,fail_audit_at=None):
    case=VenueReaderTests();case.setUp()
    try:
        with tempfile.TemporaryDirectory() as directory:
            private=Path(directory).resolve();model=SimpleNamespace(
                now=finite.ACTIVATED*1000+120000,calls=[],events=[],journals=[],maximum_open=0,audit_calls=0)
            specs=[('minute','BNB'),('minute','BTC')]
            specs.extend((kind,'BTC') for kind in cycle.venue_candidate.grouped.METRIC_KINDS)
            specs.extend((('daily','ETH'),('daily','BTC')))
            templates=[];native={};responses={}
            for kind,base in specs:
                value=fixture(kind,count=2 if kind=='daily' else 8)[0]
                inst=replace(value.frontier.instrument,inst_id=base+'-USDT-SWAP',base=base)
                value=replace(value,frontier=replace(value.frontier,instrument=inst))
                step=value.frontier.validate();request=value.request()
                body=encoded(dict(code='0',data=[original(kind,stamp) for stamp in
                    reversed(range(value.start_ms,value.end_ms,step))]))
                responses[(request.path,encoded(request.params()))]=body
                native[kind,base]=[request.normalize(original(kind,stamp),observed_ms=model.now,
                    source_sha256=hashlib.sha256(body).hexdigest())
                    for stamp in range(value.start_ms,value.end_ms,step)]
                templates.append(value)

            entries={};descriptors={};manifest=None
            families=((cycle.OHLCV_ID,'bars',24,('BNB','BTC'),'minute'),
                (cycle.METRICS_ID,'metrics',24,('BTC',),'open_interest'),
                (cycle.DAILY_ID,'bars',18,('ETH','BTC'),'daily'))
            for dataset,kind,scale,bases,native_kind in families:
                series=[]
                for base in bases:
                    window=next(w for w in templates if w.frontier.kind==native_kind
                        and w.frontier.instrument.base==base)
                    if kind=='metrics':
                        rows,_=projection.metrics_projection([row for feature in
                            cycle.venue_candidate.grouped.METRIC_KINDS for row in native[feature,base]])
                    else:rows=[projection.bar_projection(row) for row in native[native_kind,base]]
                    old=[row for row in rows if row['time']<window.frontier.certified_end_ms]
                    series.append([old])
                ranking=window.frontier.certified_end_ms
                membership=[] if dataset!=cycle.DAILY_ID else [
                    (preset,ranking,ranking+DAY,base+'-USDT-SWAP',ranking-DAY,0)
                    for preset in DAILY_PRESETS if not preset.endswith('_spot') for base in bases]
                descriptor,report=case.publish(series,dataset=dataset,kind=kind,scale=scale,membership=membership)
                source=case.root/report['index']['path']
                step=DAY if dataset==cycle.DAILY_ID else MINUTE if dataset==cycle.OHLCV_ID else 5*MINUTE
                with sqlite3.connect(source) as db:
                    db.execute('UPDATE coverage SET end_ms=(SELECT last_ms+? FROM series WHERE id=series_id)',(step,))
                family='metrics' if kind=='metrics' else 'ohlcv'
                target=case.root/f'crypto/okx/{family}/dataset={dataset}/snapshot=GENERATED_OLD/index.sqlite'
                target.parent.mkdir(parents=True);source.rename(target)
                report['index']=dict(path=str(target.relative_to(case.root)),
                    bytes=target.stat().st_size,sha256=hashlib.sha256(target.read_bytes()).hexdigest())
                descriptor.write_text(json.dumps(report))
                manifest=json.loads((case.root/'_primus_metadata/release_manifest.json').read_bytes())
                entry=manifest['datasets'][0]
                entry['release_index_reference']['sha256']=hashlib.sha256(descriptor.read_bytes()).hexdigest()
                entries[dataset]=entry;descriptors[dataset]=report
            manifest['datasets']=list(entries.values());write_release_manifest(case.root,manifest)
            manifest_raw=(case.root/'_primus_metadata/release_manifest.json').read_bytes()
            pin=hashlib.sha256(manifest_raw).hexdigest();windows=[]
            for value in templates:
                inst=value.frontier.instrument;kind=value.frontier.kind
                proof=public.probe(case.root,kind,inst,manifest_sha256=pin,
                    guard=lambda:None,charge=lambda *args:None)
                cert=proof['certificate']
                frontier,_=public._certificate(kind,inst,cert['series_summary'],proof['rows'],
                    snapshot=cert['snapshot_sha256'],index=cert['index'],witness=proof['physical'])
                windows.append(replace(value,frontier=frontier))
            with closing(sqlite3.connect(private/'finite.sqlite',isolation_level=None)) as fdb:
                activation='a'*64;scope='b'*64;token='7'*64
                finite.create(fdb,binding=activation,now_ms=model.now)
                finite.reserve(fdb,binding=activation,token=token,stage='F4',kind='WORKER',
                    source_sha='d'*64,budget=finite.costs(cpu_millis=1000000,read_bytes=1024**3,
                        output_bytes=16*1024**2,requests=32,response_bytes=8*1024**2),now_ms=model.now)
                with DailyLedger(private/'daily.sqlite',binding=meter.binding(activation,scope),
                        policy_digest=meter.policy(scope),now_ms=model.now) as shared:
                    dual=meter.CommissionLedger(shared,fdb,activation=activation,token=token,scope=scope,now_ms=model.now)
                    pauses=Registry(shared,activation=activation,scope=scope)
                    wire_root=private/'wire';wire_root.mkdir()
                    def transport(url,timeout,maximum):
                        parsed=urlsplit(url);params=dict(parse_qsl(parsed.query))
                        model.calls.append((parsed.path,deepcopy(params)));model.now+=1010
                        return responses[parsed.path,encoded(params)],dict(http_status=200)
                    wire=VenueWire(venue_windows=tuple(windows),pauses=pauses,ledger=dual,
                        root=wire_root,cycle=CYCLE,clock_ms=lambda:model.now,guard=lambda n:None,
                        growth=lambda:4096,transport=transport)
                    instance=object.__new__(cycle.Cycle)  # fixture-only Session; no real admission
                    instance.s=SimpleNamespace(reg=dict(manifest_sha256=pin),pauses=pauses)
                    instance.ongoing=False;instance.windows=tuple(windows);instance.cycle=CYCLE
                    instance.deadline=model.now+3600000
                    instance.root=private/'cycle';instance.root.mkdir()
                    instance.candidate=private/'candidate';instance.candidate.mkdir()
                    instance.guard=lambda:None;instance.charge=lambda *args:None
                    instance.emit=model.events.append;instance.wire=lambda:wire
                    original_audit=cycle.venue_candidate.grouped.acceptance.audit_venue
                    original_init=HistoryJournal.__init__
                    def tracked_init(journal,*args,**kwargs):
                        original_init(journal,*args,**kwargs);model.journals.append(journal)
                        model.maximum_open=max(model.maximum_open,
                            sum(not old.lock.closed for old in model.journals))
                    def inspect_audit(journal,*args,**kwargs):
                        model.audit_calls+=1
                        if model.audit_calls==fail_audit_at:raise RuntimeError('FIXTURE_ORIGINAL_AUDITOR_FAILURE')
                        return original_audit(journal,*args,**kwargs)
                    with patch.object(cycle,'CANONICAL',case.root),patch.object(cycle,'time',
                            SimpleNamespace(time=lambda:model.now/1000)),patch.object(
                            cycle.venue_candidate.grouped.acceptance,'audit_venue',side_effect=inspect_audit),\
                            patch.object(HistoryJournal,'__init__',new=tracked_init):
                        yield SimpleNamespace(instance=instance,model=model,wire=wire,entries=entries,
                            descriptors=descriptors,storage=case.root,private=private,pin=pin,
                            manifest_raw=manifest_raw,shared=shared,finite=fdb,token=token)
    finally:case.doCleanups()
