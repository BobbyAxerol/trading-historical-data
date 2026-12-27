"""Full existing chain-file validation and indexed native reader conformance.

No provider calls, raw deletion, new Parquet states or shared publication.
Current contract multipliers/tick bands are never applied to historical data.
"""
import collections
import copy
import datetime as dt
import hashlib
import json
from pathlib import Path
import time

from .core30 import BookEvidence
from .numeric_archive import atomic_json,sha,table_digest
from loaders.okx_archive import QualifiedBookState
from loaders.okx_derivative_books import DATASET_ID,derivative_identity,native_profile


def records(table):
    """Decode one <=8MiB group, avoiding millions of Arrow scalar calls."""
    base=[table.column(i).to_pylist() for i in range(5)]
    sides=[]
    for side in ('bids','asks'):
        values=table.column(side).combine_chunks()
        offsets=values.offsets.to_pylist()
        flat=[values.values.field(k).to_pylist() for k in ('price','quantity','order_count')]
        sides.append((offsets,flat))
    for local in range(table.num_rows):
        row=[v[local] for v in base]
        for offsets,flat in sides:
            a,b=offsets[local:local+2]
            row.append(list(zip(*(v[a:b] for v in flat))))
        yield local,row


def run(output,*,guard):
    import pyarrow.parquet as pq
    from storage_manifest import read_release_manifest,write_release_manifest
    from loaders.okx_replay import CONTRACT,HistoricalDataCoverage,HistoricalOrderBook
    from loaders.okx_options import HistoricalOptionChain,HistoricalOptionEvents
    from loaders.okx_books import _levels_at
    started=time.monotonic()
    output=Path(output)
    packet=json.loads((output/'packet.json').read_text())
    root=output/'derivatives-shadow'
    prefix=root/'crypto/okx/eth_coin_derivatives/version=v1'
    prefix.mkdir(parents=True)
    days=[];contracts={};totals=collections.Counter();sample_rows={};day_reports=[]
    proof=dict(status='NATIVE_ETH_DERIVATIVE_SOURCE_PASS',profile=native_profile(),
        producer_certified=False,source_sequence_available=False,economic_conversion=False,
        engine_counterpart='NOT_REQUIRED_CONTRACT_OWNED_BY_THIS_REPOSITORY',
        evidence_basis='DOCUMENTED_NATIVE_PRODUCT_UNITS_AND_INDEPENDENT_ARCHIVE_RECONSTRUCTION',
        scope='EXISTING_2026_11_01_CHAIN_FILES_ONLY',families=[])
    for source in packet['derivatives_input']:
        guard()
        receipt=Path('/prior-pilot')/source['directory']/'result.json'
        if sha(receipt)!=source['receipt_sha256']:raise RuntimeError('source numeric receipt changed')
        doc=json.loads(receipt.read_text());variant=doc['variants']['i64-zstd6']
        part=root/source['part_relative']
        if part.stat().st_size!=variant['bytes'] or sha(part)!=variant['sha256']:
            raise RuntimeError('pinned chain Parquet changed')
        evidence={};references={};member_index={};groups=[];prefix_digests={}
        prior_ordinal=None;counts=collections.Counter()
        with pq.ParquetFile(part) as reader:
            if reader.metadata.num_rows!=doc['rows'] or reader.num_row_groups!=len(variant['row_groups']):
                raise RuntimeError('chain footer mismatch')
            for group,metadata in enumerate(variant['row_groups']):
                guard()
                if metadata['arrow_bytes']>8*1024**2:raise RuntimeError('source group above admitted bound')
                table=reader.read_row_group(group,use_threads=False)
                if table.get_total_buffer_size()>8*1024**2 or table_digest(table)!=metadata['logical_sha256']:
                    raise RuntimeError('all-group exact source readback mismatch')
                groups.append({k:metadata[k] for k in ('rows','arrow_bytes','min_ts_ms','max_ts_ms')})
                for local,row in records(table):
                    ordinal,offset,name,action,stamp,bids,asks=row
                    if prior_ordinal is not None and ordinal<prior_ordinal:raise RuntimeError('chain member order regression')
                    prior_ordinal=ordinal
                    if name not in evidence:
                        if ordinal>=len(doc['members']) or doc['members'][ordinal]['instrument']!=name:
                            raise RuntimeError('native member identity mismatch')
                        identity=derivative_identity(name)
                        if identity is None or identity['inst_type']!=doc['raw']['inst_type']:
                            raise RuntimeError('wrong ETH coin dated identity')
                        evidence[name]=BookEvidence()
                        references[name]=QualifiedBookState(dict(native_profile(),evidence_sha256=source['receipt_sha256']))
                        prefix_digests[name]=hashlib.sha256()
                        member_index[name]=dict(ordinal=ordinal,first_ms=stamp,last_ms=stamp,groups=[],snapshots=[],rows=0)
                    item=member_index[name]
                    if ordinal!=item['ordinal'] or offset!=item['rows']:raise RuntimeError('source member offset discontinuity')
                    if not item['groups'] or item['groups'][-1]!=group:item['groups'].append(group)
                    if action==0:item['snapshots'].append(dict(group=group,local_row=local,ts_ms=stamp))
                    evidence[name].accept(row,group,local)
                    # Bounded independent production-state/reference comparison
                    # for EVERY member, not only current/surviving contracts.
                    if item['rows']<512:
                        got=references[name].apply(action=action,bids=bids,asks=asks,cursor=(ordinal,offset),depth=100)
                        expected=tuple(tuple((p,*side[p]) for p in sorted(side,reverse=index==0)[:100])
                                       for index,side in enumerate(evidence[name].sides))
                        if got!=expected:raise RuntimeError('independent L100 reconstruction mismatch')
                        prefix_digests[name].update(json.dumps([offset,stamp,got],separators=(',',':')).encode()+b'\n')
                        if len(sample_rows.setdefault(name,[]))<64:sample_rows[name].append(row)
                    item['rows']+=1;item['last_ms']=stamp
                    counts['rows']+=1
                atomic_json(output/'derivative-progress.json',dict(status='QUALIFYING_EXISTING_CHAIN',
                    family=doc['raw']['product'],groups=group+1,total_groups=reader.num_row_groups,
                    rows=counts['rows'],members=len(evidence),seconds=time.monotonic()-started))
        metrics=collections.Counter()
        rejected=[]
        for name,audit in evidence.items():
            item=member_index[name]
            if item['rows']!=doc['members'][item['ordinal']]['rows']:raise RuntimeError('whole-member source count mismatch')
            metrics.update(audit.metrics)
            bad=bool(audit.metrics.get('updates_without_bootstrap') or audit.metrics.get('crossed_candidate_states'))
            item.update(status='REJECTED' if bad else 'PASS',metrics=dict(audit.metrics),
                maximum_depth=audit.maximum_depth,first_failure=audit.first_failure,
                reference_prefix_rows=min(item['rows'],512),reference_prefix_sha256=prefix_digests[name].hexdigest())
            if bad:rejected.append(name)
        day=doc['raw']['day'];start=int(dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
        day_result=dict(status='NATIVE_ETH_DERIVATIVE_DAY_PASS',day=day,start_ms=start,end_ms=start+86400000,
            family=doc['raw']['product'],source_receipt_sha256=source['receipt_sha256'],raw=doc['raw'],
            part=dict(path=source['part_relative'],bytes=variant['bytes'],sha256=variant['sha256']),
            members=member_index,groups=groups,rows=counts['rows'],rejected_members=rejected,
            gzip_eof_crc=variant['gzip_eof_crc'],logical_readback='PASS_REHASHED_ALL_NUMERIC_GROUPS')
        path=prefix/(doc['raw']['inst_type'].lower()+'-'+day+'.json')
        atomic_json(path,day_result)
        ref=dict(path=str(path.relative_to(root)),sha256=sha(path))
        for name,item in member_index.items():
            # Rejected members remain in the explicit report, never quietly
            # enter accepted coverage or cause the source day to disappear.
            if item['status']=='PASS':contracts.setdefault(name,dict(segments=[]))['segments'].append(ref)
        totals.update(metrics)
        day_reports.append(dict(family=doc['raw']['product'],rows=counts['rows'],members=len(member_index),
            rejected_members=rejected,metrics=dict(metrics),part_bytes=variant['bytes'],
            reference_rows=sum(x['reference_prefix_rows'] for x in member_index.values())))
        proof['families'].append(dict(day=day,source_receipt_sha256=source['receipt_sha256'],
                                     part_sha256=variant['sha256'],reference_members=len(evidence)))
    proof_path=prefix/'qualification.json';atomic_json(proof_path,proof)
    bundle=dict(status='PASS_NATIVE_ETH_DERIVATIVES',consumer_released=True,
        acceptance_context='ISOLATED_OPERATOR_SHADOW_ONLY_NOT_SHARED_PUBLICATION',contract_version=CONTRACT,
        profile=native_profile(),qualification_reference=dict(path=str(proof_path.relative_to(root)),sha256=sha(proof_path)),
        instruments=contracts)
    bundle_path=prefix/'bundle.json';atomic_json(bundle_path,bundle)
    release=copy.deepcopy(read_release_manifest('/storage'))
    if any(d['dataset_id']==DATASET_ID for d in release['datasets']):raise RuntimeError('unexpected existing shared derivative dataset')
    release['datasets'].append(dict(dataset_id=DATASET_ID,canonical_schema_version='okx.native_messages.numeric.v1',
        partition_layout_version='immutable-chain-member-index-v1',supported_loader_contract_versions=[CONTRACT],
        source_report_reference=str(proof_path.relative_to(root)),release_index_reference=dict(path=str(bundle_path.relative_to(root)),sha256=sha(bundle_path))))
    write_release_manifest(root,release)
    smokes=public_smokes(root,guard=guard)
    result=dict(status='EXISTING_DERIVATIVES_NATIVE_QUALIFICATION_PASS',days=day_reports,
        total_rows=sum(d['rows'] for d in day_reports),members=sum(d['members'] for d in day_reports),
        rejected_members=sum(len(d['rejected_members']) for d in day_reports),
        reference_rows=sum(d['reference_rows'] for d in day_reports),public_reader_smokes=smokes,
        all_numeric_group_readback=True,shared_manifest_changed=False,consumer_installed=False,
        historical_factors_applied=False,raw_deleted=0,new_orderbook_downloads=0,
        full_30_day_option_coverage=False,contract='hmd-okx-books-v1',bundle_sha256=sha(bundle_path),
        seconds=time.monotonic()-started,engine_dependency=False)
    atomic_json(output/'derivative-result.json',result)
    return result


def public_smokes(root,*,guard):
    """Actual dense C/P/delivery conformance, reusable without re-scanning source.

    Maximum observed source-row count chooses a substantial historical member,
    not an expired first-member tie on the old 64-row sampling cap.
    """
    from loaders.okx_derivative_books import resolve_bundle
    from loaders.okx_replay import HistoricalDataCoverage,HistoricalOrderBook,_pinned_json
    from loaders.okx_options import HistoricalOptionChain,HistoricalOptionEvents
    from loaders.okx_books import _levels_at
    root=Path(root);bundle,_=resolve_bundle(root)
    contracts=bundle['instruments'];members={};seen=set()
    for name,entry in contracts.items():
        for ref in entry['segments']:
            if ref['sha256'] not in seen:
                guard()
                _,day=_pinned_json(root,ref)
                # Selection needs only first-day count/time, not every member's
                # groups/snapshots for every day of the month in RAM.
                for instrument,value in day['members'].items():
                    first=contracts[instrument]['segments'][0]
                    if first['sha256']==ref['sha256']:
                        members[instrument]={k:value[k] for k in ('rows','first_ms')}
                seen.add(ref['sha256'])
                del day,value
    def member(name):
        return members[name]
    choices=[]
    for right in ('-C','-P','DELIVERY'):
        names=[n for n in contracts if (not n.endswith(('-C','-P')) if right=='DELIVERY' else n.endswith(right))]
        # Choose substantial actual members, retaining all short/expired IDs in
        # the index. This selection is a test scope, not a backtest universe.
        name=max(names,key=lambda n:member(n)['rows'])
        choices.append(name)
    smokes=[]
    for name in choices:
        guard()
        a=member(name)['first_ms'];b=min(a+60000,derivative_identity(name)['nominal_expiry_ms'])
        def iso(ms):return dt.datetime.fromtimestamp(ms/1000,dt.timezone.utc).isoformat()
        request=dict(venue='OKX',instruments=[name],start_date=iso(a),end_date=iso(b),end_exclusive=True,depth=100,check_val=True)
        HistoricalDataCoverage(storage_root=root).check(request).require('book_replay')
        digests=[];rowcounts=[];first_cursor=None;first_count=0
        for target in (65536,1024*1024):
            h=hashlib.sha256();count=0
            with HistoricalOrderBook(storage_root=root).open_replay(**request,target_bytes=target) as session:
                for batch in session.iter_batches(max_rows=32):
                    for i in range(batch.num_rows):
                        h.update(json.dumps([batch.column('row_offset')[i].as_py(),batch.column('event_ts_ms')[i].as_py(),
                            _levels_at(batch.column('bids'),i),_levels_at(batch.column('asks'),i)],separators=(',',':')).encode()+b'\n')
                    count+=batch.num_rows
                    if first_cursor is None:first_cursor=session.continuation;first_count=count
            digests.append(h.hexdigest());rowcounts.append(count)
        if digests[0]!=digests[1] or rowcounts[0]==0 or rowcounts[0]!=rowcounts[1]:raise RuntimeError('actual derivative chunk mismatch')
        resumed=0
        with HistoricalOrderBook(storage_root=root).open_replay(**request,target_bytes=65536,after=first_cursor) as session:
            for batch in session.iter_batches(max_rows=32):resumed+=batch.num_rows
        if resumed+first_count!=rowcounts[0]:raise RuntimeError('actual derivative continuation lost/duplicated records')
        smoke=dict(instrument=name,rows=rowcounts[0],resumed_rows=resumed,digest=digests[0],status='PASS_INSTALLED_PUBLIC_READER')
        if name.endswith(('-C','-P')):
            frame=HistoricalOptionChain(storage_root=root).load_asof(venue='OKX',underlying='ETH',settlement_scope='coin',
                as_of=iso(min(a+1000,b-1)),quote_source='observed',max_quote_age_ms=120000,
                selection_policy='explicit_instruments',instruments=[name])
            if len(frame)!=1 or frame.iloc[0]['price_ccy']!='ETH':raise RuntimeError('actual option asof BBO mismatch')
            quotes=sum(batch.num_rows for batch in HistoricalOptionEvents(storage_root=root).iter_batches(**{k:v for k,v in request.items() if k!='depth'},event_kind='quote',target_bytes=65536))
            if quotes!=rowcounts[0]:raise RuntimeError('actual option quote events lost native timestamps')
            smoke['asof_quote']='PASS';smoke['quote_rows']=quotes
        smokes.append(smoke)
    return smokes
