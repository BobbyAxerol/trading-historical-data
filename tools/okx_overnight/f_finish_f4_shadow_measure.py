"""Whole OLD accepted six-family hash/link/SDK cost, NOT a new release.

Actual same-mount host IO; never pretend a RO container bind can hardlink
across mounts. Only exact selected OLD files are hashed and linked into ONE
private shadow. Source payloads/manifest are not written. Link ctime changes
are intentional. Caller holds normal slot and meters actual bounded unit.
"""
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import resource
import time

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from storage_manifest import read_release_manifest,release_manifest_path,write_release_manifest
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight.a1_meter import process_io
from tools.okx_overnight.f_finish_f4_release import Inventory,CONTRACTS
from tools.okx_overnight import f_finish_f4_consumer as consumer

MIB=1024**2


def measure(storage,output,*,manifest_sha256,guard,charge,emit):
    storage,output=Path(storage),Path(output)
    require(storage.is_absolute() and storage.resolve()==storage and storage.is_dir()
        and output.is_absolute() and output.parent.resolve()==output.parent
        and not output.exists() and not output.is_relative_to(storage)
        and output.parent.stat().st_dev==storage.stat().st_dev,
        'F4_MEASURE_NEW_PRIVATE_HOST_SAME_MOUNT_OUTPUT')
    guard();output.mkdir(mode=0o700)
    exclusive_json(output/'NOT_FOR_RELEASE.json',dict(
        status='OLD_ACCEPTED_SNAPSHOT_COST_ONLY_NO_NEW_ACCEPTANCE',consumer_released=False))
    manifest=release_manifest_path(storage)
    def check():
        guard();raw=manifest.read_bytes();charge('read_bytes',len(raw))
        require(hashlib.sha256(raw).hexdigest()==manifest_sha256,'F4_MEASURE_ORIGINAL_MANIFEST_PIN')
    check();document=read_release_manifest(storage)
    entries={v['dataset_id']:v for v in document['datasets']};reports=[];scans={}
    def timed(name,call):
        guard();cpu=time.process_time();wall=time.monotonic();reads=process_io()['rchar']
        value=call();guard()
        report=dict(phase=name,cpu_seconds=time.process_time()-cpu,
            wall_seconds=time.monotonic()-wall,rchar_bytes=process_io()['rchar']-reads,
            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        reports.append(report);emit(report);return value
    with Inventory(output/'inventory.sqlite',{'canonical':storage},guard=guard,charge=charge) as inv:
        def add(ref,role):
            name=consumer.relative(ref['path']);node=(storage/name).stat()
            require('bytes' not in ref or ref['bytes']==node.st_size,'F4_MEASURE_EXACT_REFERENCE_SIZE')
            inv.add(name,origin='canonical',relative=name,sha256=ref['sha256'],length=node.st_size,role=role)
        def register():
            for dataset in consumer.IDS:
                guard();ref=entries[dataset]['release_index_reference'];add(ref,'descriptor')
                raw=(storage/ref['path']).read_bytes();charge('read_bytes',len(raw))
                require(len(raw)<=4*MIB and hashlib.sha256(raw).hexdigest()==ref['sha256'],
                    'F4_MEASURE_EXACT_DESCRIPTOR')
                body=strict_json(raw);require(body['contract']==CONTRACTS[dataset],'F4_MEASURE_SAME_CONTRACT')
                if 'qualification_reference' in body:add(body['qualification_reference'],role='proof')
                if dataset==consumer.IDS[3]:
                    require(0<len(body['series'])<=32,'F4_MEASURE_BOUNDED_CORE_PROFILES')
                    for profile in body['series']:
                        require(0<len(profile['parts'])<=8192,'F4_MEASURE_BOUNDED_CORE_PARTS')
                        for part in profile['parts']:add(part,'payload')
                else:
                    ref=body['index'];add(ref,'index');key=(ref['path'],ref['sha256'])
                    if key not in scans:
                        scans[key]=inv.index_parts(dict(relative=ref['path'],bytes=ref['bytes'],sha256=ref['sha256']),
                            origin='canonical',kind='venue' if dataset in consumer.IDS[:3] else 'liquidity',
                            resolve=lambda name:('canonical',name))
                    if dataset in consumer.IDS[4:]:add(body['coverage_catalogue_reference'],'catalogue')
            return inv.count
        count=timed('whole_original_inventory_registration',register)
        shadow=output/'shadow';staged=timed('whole_original_hash_and_same_inode_shadow',lambda:inv.stage(shadow))
    check();write_release_manifest(shadow,document)
    from data_loader import (CryptoOKX1m,OKXFuturesMetrics5m,OKXDailyMatrix,
        OkxMarketHistory,HistoricalRfqExecutions,HistoricalNitroHistory)
    classes=(CryptoOKX1m,OKXFuturesMetrics5m,OKXDailyMatrix,OkxMarketHistory,
        HistoricalRfqExecutions,HistoricalNitroHistory)
    def queries(root):
        results=[]
        for dataset,cls in zip(consumer.IDS,classes):
            guard();ref=entries[dataset]['release_index_reference']
            body=strict_json((root/ref['path']).read_bytes());reader=cls(storage_root=root)
            request=consumer.selector(root,dataset,body,reader=reader)
            if dataset==consumer.IDS[3]:
                stamp=lambda n:datetime.fromtimestamp(n/1000,timezone.utc).isoformat()
                iterator=reader.iter_batches(kind=request['kind'],identities=[request['identity']],
                    start_date=stamp(request['start_ms']),end_date=stamp(request['end_ms']),
                    end_exclusive=True,snapshot_id=ref['sha256'],target_bytes=65536,
                    check_val=True,**request['filters'])
                try:
                    batch=next(iterator,None);require(batch is not None and batch.num_rows==1,
                        'F4_MEASURE_ONE_OLD_INDEX_EVENT')
                    rows=batch.to_pylist();require(next(iterator,None) is None,'F4_MEASURE_ONE_EVENT_ONLY')
                finally:iterator.close()
                paging=dict(rows=1,cursor_not_applicable=True)
            else:rows,paging=consumer.page_probe(reader,request,guard)
            raw=json.dumps(consumer.exact(rows),sort_keys=True,separators=(',',':')).encode()
            results.append(dict(dataset_id=dataset,request=request,sha256=hashlib.sha256(raw).hexdigest(),**paging))
        return results
    before=timed('six_original_sdk_tail_queries',lambda:queries(storage))
    after=timed('six_private_shadow_sdk_tail_queries',lambda:queries(shadow))
    require(before==after,'F4_MEASURE_EXACT_OLD_SHADOW_QUERY_AND_CURSOR_PARITY');check()
    result=dict(status='F4_WHOLE_OLD_SHADOW_COST_NOT_COMMISSIONING',manifest_sha256=manifest_sha256,
        inventory_files=count,staged=staged,measured=reports,queries=after,
        provider_requests=0,actual_user_units=0,canonical_manifest_written=False,
        source_payload_copied=False,link_ctime_changes_intentional=True,
        consumer_released=False,updater_commissioned=False)
    exclusive_json(output/'measurement.json',result);guard();return result
