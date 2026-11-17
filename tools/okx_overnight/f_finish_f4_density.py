"""Read-only six-family plan + WHOLE immutable-index density benchmark.

No launch/admission/provider/publication. Output is private, NEVER a candidate.
The liquidity timing uses the actual old locator plus ONE synthetic metadata
event, without a Parquet payload; it CANNOT pass source/native/reader release.
This measures the original row-copy/validation path, not a tiny extrapolation.
"""
import hashlib
import os
from pathlib import Path
import resource
import sqlite3
import time

from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from loaders.okx_liquidity import NITRO_ID,RFQ_ID
from loaders.okx_venue import OHLCV_ID,METRICS_ID,DAILY_ID
from tools.okx_overnight.a1_meter import process_io
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight.f_finish_f4_cycle import freeze
from tools.okx_overnight.f_finish_f4_history_public import PublicHistory
from tools.okx_overnight.f_finish_f4_index import TailIndex
from tools.okx_overnight import f_finish_f4_liquidity_union as u

MIB=1024**2


def probe(storage,output,*,manifest_sha256,now_ms,guard,charge,emit):
    """Caller independently meters actual cgroup/rchar/allocation/fixed clock."""
    storage,output=Path(storage),Path(output)
    require(callable(guard) and callable(charge) and callable(emit), 'F4_DENSITY_EXPLICIT_METERS')
    guard()
    require(storage.is_absolute() and storage.resolve()==storage and storage.is_dir()
        and os.statvfs(storage).f_flag&os.ST_RDONLY and output.is_absolute()
        and not output.exists() and output.parent.resolve()==output.parent
        and output.parent.stat().st_dev==storage.stat().st_dev
        and not output.is_relative_to(storage),'F4_DENSITY_READONLY_STORAGE_NEW_PRIVATE_SAME_VOLUME_OUTPUT')
    output.mkdir(mode=0o700);exclusive_json(output/'NOT_FOR_RELEASE.json',dict(
        status='DENSITY_BENCHMARK_WITH_SYNTHETIC_LOCATOR_EVENT_NO_PAYLOAD',consumer_released=False))
    reports=[]
    def measure(name,call):
        guard();start=time.monotonic();cpu=time.process_time();reads=process_io()['rchar']
        result=call();guard()
        reports.append(dict(phase=name,cpu_seconds=time.process_time()-cpu,
            wall_seconds=time.monotonic()-start,rchar_bytes=process_io()['rchar']-reads,
            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))
        emit(dict(phase=name,measurement=reports[-1]));return result
    plan,proof,entries,descriptors=measure('actual_all_six_plan',lambda:freeze(storage,
        manifest_sha256=manifest_sha256,now_ms=now_ms,guard=guard,charge=charge,emit=emit))
    exclusive_json(output/'request-plan.json',plan);exclusive_json(output/'input-proof.json',proof)
    charge('output_bytes',len(encoded(plan))+len(encoded(proof))+4096)
    private=output/'metadata-only';private.mkdir(mode=0o700);copies=[]
    for dataset in (OHLCV_ID,METRICS_ID,DAILY_ID):
        family='metrics' if dataset==METRICS_ID else 'ohlcv'
        prefix=f'crypto/okx/{family}/dataset={dataset}/snapshot=density-only'
        def copy():
            index=TailIndex(storage,private,dataset_id=dataset,
                snapshot_sha256=entries[dataset]['release_index_reference']['sha256'],
                index=descriptors[dataset]['index'],prefix=prefix,guard=guard,charge=charge)
            try:return dict(dataset_id=dataset,metadata_counts=index.counts,bytes=index.path.stat().st_size,
                no_new_tail=True,not_a_release=True)
            finally:index.close()
        copies.append(measure('original_full_index_backup_'+dataset,copy))
    with PublicHistory(storage,manifest_sha256=manifest_sha256,guard=guard,charge=charge) as public:
        body,pin=public.descriptor(NITRO_ID);other,other_pin=public.descriptor(RFQ_ID)
        require(pin==other_pin and body==other,'F4_DENSITY_ONE_ORIGINAL_SHARED_LIQUIDITY_LOCATOR')
        reader=public.liquidity_reader('nitro_candle');ref=body['index']
        original=u.LocatorPin(reader.index,ref['sha256'],ref['bytes'],pin,encoded(body))
        base=measure('original_full_liquidity_allocator_validation',lambda:u.authenticated_id_base(
            original,guard=guard,charge=charge))
        # Explicit SYNTHETIC INDEX-ONLY fixture, never source/canonical market
        # data. The referenced part intentionally DOES NOT EXIST.
        synthetic=output/'synthetic-incoming.sqlite';charge('output_bytes',MIB)
        row_id=base.original_max_row_id+1
        with sqlite3.connect(synthetic) as db:
            db.executescript(u.SCHEMA)
            db.execute('INSERT INTO parts VALUES(?,?,?,?,?)',(1,
                'crypto/okx/liquidity/fixture-density-only/NO_REAL_PAYLOAD.parquet','0'*64,1,1))
            db.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?)',(
                1,'nitro_candle','ETH-USDT_ETH-USDT-SWAP','1m',1,60000,60000))
            db.execute('INSERT INTO events VALUES(?,?,?,?,?,?)',(row_id,1,60000,1,1,b'\0'*32))
        charge('read_bytes',synthetic.stat().st_size)
        descriptor=encoded(dict(status='ACCEPTED_PUBLIC_SNAPSHOT',contract=u.CONTRACT,
            fixture_only=True,NO_REAL_PAYLOAD=True,consumer_released=False,
            index=dict(path='crypto/okx/liquidity/fixture-density-only/incoming.sqlite',
                sha256=hashlib.sha256(synthetic.read_bytes()).hexdigest(),bytes=synthetic.stat().st_size),
            watermarks=[row_id,1]))
        incoming=u.LocatorPin(synthetic,hashlib.sha256(synthetic.read_bytes()).hexdigest(),
            synthetic.stat().st_size,hashlib.sha256(descriptor).hexdigest(),descriptor)
        union=measure('original_WHOLE_liquidity_union_with_ONE_synthetic_metadata_event',lambda:u.union_locators(
            original,incoming,output/'NOT_FOR_RELEASE-union.sqlite',base=base,
            external_audit_sha256=hashlib.sha256(b'DENSITY_ONLY_NO_SOURCE_AUDIT').hexdigest(),
            guard=guard,charge=charge))
        require(union['incoming_events_retained']==1 and union['old_events_preserved']+1==union['rows']
            and not union['data_accepted'] and not union['external_audit_verified'] and not union['consumer_released'],
            'F4_DENSITY_REAL_ALL_OLD_METADATA_NOT_ACCEPTED_GENERATED_EVENT')
        public.check()
    result=dict(status='F4_ACTUAL_WHOLE_METADATA_DENSITY_NOT_COMMISSIONING',manifest_sha256=manifest_sha256,
        measured=reports,venue_copies=copies,liquidity_union=union,
        native_plans=len(proof['venues']['native_plans']),physical_venue_tails=proof['venues']['physical_sdk_tails'],
        core_profiles=len(proof['core_profiles']),native_windows=len(plan['native_windows']),
        synthetic_events=1,synthetic_payload_files=0,whole_provider_dispatch_tested=False,
        old_payloads_rewritten=False,provider_requests=0,consumer_released=False,updater_commissioned=False)
    exclusive_json(output/'density-result.json',result);guard();return result
