"""Bounded real-source hypothesis audit. NEVER creates a qualified profile.

Later snapshots are new events, not independent venue checksums. Reference
agreement proves implementation consistency under a hypothesis, not that
the venue promises that hypothesis or historical economic quantity units.
"""
from __future__ import annotations
from collections import Counter
import hashlib
import json
from pathlib import Path

from .core30 import BookEvidence
from .numeric_archive import ArchiveError, atomic_json, sha
from loaders.okx_books import _levels_at

MODES=('absolute_delete_zero','additive_delete_zero','absolute_ignore_zero')


class HypothesisAudit:
    def __init__(self):
        self.evidence=BookEvidence()
        self.states=None
        self.metrics=Counter()
        self.witnesses={}
        self.digest=hashlib.sha256()
        self.maximum_depth=[0,0]

    def accept(self,record,group,local):
        action=record[3]
        cursor=(record[0],record[1])
        if action==0:
            current=[{p:(q,n) for p,q,n in entries if p>0} for entries in record[5:7]]
            if self.states is not None:
                self.metrics['later_snapshots']+=1
                for mode,state in self.states.items():
                    if state is not None:self.metrics[mode+'_prior_equal_snapshot']+=state==current
            self.states={mode:[dict(s) for s in current] for mode in MODES}
        else:
            if self.states is None:raise ArchiveError('audit missing source bootstrap')
            for side,entries in enumerate(record[5:7]):
                baseline=self.states['absolute_delete_zero'][side]
                for price,qty,count in entries:
                    previous=baseline.get(price)
                    kind=('delete_existing' if qty==0 and previous else
                          'replace_changed_existing' if qty>0 and previous and previous!=(qty,count) else None)
                    if kind and kind not in self.witnesses:
                        self.witnesses[kind]=dict(member=cursor[0],row=cursor[1],ts_ms=record[4],
                            side=('bids','asks')[side],price_i64=price,before=previous,
                            source_quantity_i64=qty,source_order_count=count,
                            candidate_after=None if qty==0 else (qty,count))
                    self.metrics['zero_quantity_entries']+=qty==0
                    self.metrics['zero_existing_entries']+=qty==0 and previous is not None
                    self.metrics['positive_changed_existing']+=kind=='replace_changed_existing'
                for mode,states in self.states.items():
                    if states is None:continue
                    state=states[side]
                    for price,qty,count in entries:
                        if qty==0:
                            if mode!='absolute_ignore_zero':state.pop(price,None)
                        else:
                            value=state.get(price,(0,0))[0]+qty if mode=='additive_delete_zero' else qty
                            state[price]=(value,count)
                    if len(state)>4096:
                        self.metrics[mode+'_resource_bound_stops']+=1
                        self.states[mode]=None
            self.metrics['empty_updates']+=not record[5] and not record[6]
        self.evidence.accept(record,group,local)
        current=self.states['absolute_delete_zero']
        if current!=self.evidence.sides:raise ArchiveError('independent candidate implementations disagree')
        projected=[sorted(state.items(),reverse=side==0)[:100] for side,state in enumerate(current)]
        self.maximum_depth=[max(a,len(b)) for a,b in zip(self.maximum_depth,current)]
        self.digest.update(json.dumps([cursor,record[4],action,projected],separators=(',',':')).encode()+b'\n')
        self.metrics['rows']+=1

    def report(self):
        return dict(status='CANDIDATE_IMPLEMENTATION_CONSISTENT_NOT_SOURCE_QUALIFIED',
            metrics=dict(self.metrics),maximum_native_depth=self.maximum_depth,
            candidate_projection_digest=self.digest.hexdigest(),witnesses=self.witnesses,
            replay_qualified=False,consumer_released=False,economic_conversion=False,
            snapshot_comparison_is_checksum=False,sequence_continuity='UNVERIFIABLE_NO_SEQUENCE')


def run(output,*,guard):
    import pyarrow.parquet as pq
    output=Path(output)
    packet=json.loads((output/'packet.json').read_text())
    root=Path(packet['okx_input_root']).resolve()
    aggregate=root/'phase_h03_core30/20261005-20261103/result.json'
    if sha(aggregate)!=packet['core30_result_sha256']:raise ArchiveError('completed aggregate changed')
    completed=json.loads(aggregate.read_text())
    if completed['completed']!=120:raise ArchiveError('CORE30 incomplete')
    cases=[];charged=0;whole=Counter();all_metrics={}
    for item in sorted(completed['results'],key=lambda r:(r['product'],r['day'])):
        metrics=item['diagnostics']['metrics'];v=all_metrics.setdefault(item['product'],Counter())
        for key in ('rows','zero_delete_entries','delete_existing_entries','replace_existing_entries',
                    'new_snapshot_barriers_after_updates','prior_candidate_equals_new_snapshot'):
            v[key]+=metrics.get(key,0)
        v['days']+=1
        if item['product']!='BETH-ETH' and item['day'] not in ('2026-10-05','2026-10-20','2026-11-03'):continue
        guard()
        receipt=Path(item['result'])
        if receipt.is_symlink() or not receipt.resolve().is_relative_to(root) or sha(receipt)!=item['result_sha256']:
            raise ArchiveError('daily receipt changed/path')
        doc=json.loads(receipt.read_text());part=Path(doc['part']['path'])
        charged+=doc['part']['bytes']
        if charged>8*1024**3:raise ArchiveError('real audit input byte cap')
        if (part.is_symlink() or not part.resolve().is_relative_to(root) or part.stat().st_size!=doc['part']['bytes']
                or sha(part)!=doc['part']['sha256'] or doc['gzip_eof_crc']!='PASS' or doc['logical_readback']!='PASS'):
            raise ArchiveError('pinned source preservation failed')
        audit=HypothesisAudit();remaining=None if item['product']=='BETH-ETH' else 4096
        with pq.ParquetFile(part) as reader:
            for group,meta in enumerate(doc['row_groups']):
                guard()
                if meta['arrow_bytes']>32*1024**2:raise ArchiveError('oversized source group')
                table=reader.read_row_group(group,use_threads=False)
                if table.get_total_buffer_size()>32*1024**2:raise ArchiveError('oversized decoded source')
                cols=[table.column(i) for i in range(7)]
                count=table.num_rows if remaining is None else min(remaining,table.num_rows)
                for local in range(count):
                    record=[col[local].as_py() for col in cols[:5]]
                    record.extend(_levels_at(cols[side],local) for side in (5,6))
                    audit.accept(record,group,local)
                if remaining is not None:
                    remaining-=count
                    if remaining==0:break
        whole['rows']+=audit.metrics['rows']
        cases.append(dict(product=item['product'],day=item['day'],scope='WHOLE_DAY' if remaining is None else 'FIRST_4096_MESSAGES',
            result_sha256=item['result_sha256'],part_sha256=doc['part']['sha256'],audit=audit.report()))
        atomic_json(output/'profile-audit-progress.json',dict(cases=len(cases),rows=whole['rows']))
    if len(cases)!=39 or sum(c['scope']=='WHOLE_DAY' for c in cases)!=30:raise ArchiveError('wrong finite audit selection')
    report=dict(status='REAL_SOURCE_HYPOTHESES_AUDITED_NOT_RELEASED',cases=cases,rows=whole['rows'],
        full_parts_rehashed_bytes=charged,whole_source_prior_diagnostics={k:dict(v) for k,v in all_metrics.items()},
        replay_qualified=False,consumer_released=False,raw_deleted=0,
        limitations=['Models compare under explicit hypotheses, not an accepted archive producer contract',
                     'Later source snapshots are new events, not independent checksums',
                     'No product-unit/historical-factor or venue-sequence certificate',
                     'Only BETH-ETH whole30 days; nine other instrument-day prefixes, not full-market L100 acceptance'])
    atomic_json(output/'profile-audit.json',report)
    return {k:report[k] for k in ('status','rows','full_parts_rehashed_bytes','replay_qualified','consumer_released')}
