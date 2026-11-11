"""Exact frozen, finite private ETH worker; delivered in reviewed ZIP, not bind.

Backfill and live cooperate inside ONE 1CPU/1GiB container. Neither changes
the existing conversion controller, release queue, production registry or data.
"""
import datetime as dt
import gzip
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import tempfile
import threading
import time
import traceback

from liquidity import (Stop, BucketDone, RfqBoundary, Store, Client, atomic, encoded, now_ms,
                       rfq_cursor, rfq_rows, history_rfq, history_candles, live_rest,
                       book_rows, base_row, digest, commit_rfq_history_page)
from liquidity_ws import PublicWS, Idle
from liquidity_parquet import compact_once, schema, row_value
from liquidity_samples import adopt_samples

ROOT = Path('/output')


def emit(value):
    line=encoded(value)+b'\n'
    log=Path('/log/progress.jsonl')
    if log.exists() and log.stat().st_size>2*1024**2:
        old=log.with_suffix('.previous.jsonl')
        os.replace(log,old)
    with log.open('ab') as out:
        out.write(line)
        out.flush()
    print(line.decode().rstrip(),flush=True)


def main():
    os.umask(0o077)
    attempt=os.environ.get('HMD_LIQUIDITY_ATTEMPT','initial')
    if attempt not in {'initial','pre-network-r1','schema-r2','sample-isolation-r3','rfq-overlap-r4','monitor-r5'}:
        raise Stop('unknown source attempt')
    reg_name={'initial':'registration.json','pre-network-r1':'registration-pre-network-r1.json',
              'schema-r2':'registration-schema-r2.json',
              'sample-isolation-r3':'registration-sample-isolation-r3.json',
              'rfq-overlap-r4':'registration-rfq-overlap-r4.json',
              'monitor-r5':'registration-monitor-r5.json'}[attempt]
    registration = json.loads((ROOT/reg_name).read_text())
    packet = registration['packet']
    if packet['gate'] != 'OWNER_APPROVED_ETH_RFQ_NITRO_FINITE_PILOT_20261111':
        raise Stop('wrong exact packet')
    if os.getuid()!=1000 or packet['btc_collector'] or packet['canonical_release'] or packet['raw_prune']:
        raise Stop('wrong UID or widened authority')
    if not (packet['memory_bytes']==1073741824 and packet['cpus']==1 and packet['total_requests']==26000):
        raise Stop('resource/request profile changed')
    import pyarrow as pa
    import pyarrow.parquet as pq
    import duckdb
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    # Tiny startup acceptance, not a background build/full-suite workload.
    sample = pa.Table.from_pylist([row_value(1,dict(record_id='startup',price='-0.5',quantity='1.000000000000000001',
                 bids=[['-2','1',None]],asks=[['-1','2','1']],source_event_ts_us=1793491200000001,
                 event_ts_ms=1793491200000))],schema=schema('startup'))
    sink = pa.BufferOutputStream()
    pq.write_table(sample,sink,compression='zstd',compression_level=6)
    if not pq.read_table(pa.BufferReader(sink.getvalue())).equals(sample,check_metadata=True):
        raise Stop('installed numeric codec roundtrip failed')
    # Exercise the exact installed writer and watermark on a tiny temporary
    # ledger BEFORE any provider call. No source bind or dependency install.
    with tempfile.TemporaryDirectory(prefix='liquidity-codec-') as tmp:
        smoke = Store(tmp,packet)
        try:
            smoke.commit([base_row('startup','ETH_PACKAGE',1793491200000,1793491200000,
                                   'old','fixture',0),
                          base_row('startup','ETH_PACKAGE',1793491200001,1793491200001,
                                   'new','fixture',1)])
            if not compact_once(smoke,lambda:None,force=True,through_id=1):
                raise Stop('installed watermark writer did not materialize')
            if compact_once(smoke,lambda:None,force=True,through_id=1):
                raise Stop('installed writer crossed watermark')
            if smoke.db.execute('SELECT count(*) FROM records WHERE part IS NULL').fetchone()[0]!=1:
                raise Stop('installed watermark readback mismatch')
        finally:
            smoke.db.close()
    startup_name='startup.json' if attempt=='initial' else 'startup-'+attempt+'.json'
    atomic(ROOT/startup_name,encoded(dict(status='PASS',pyarrow=pa.__version__,duckdb=duckdb.__version__,
                                          signed_roundtrip=True,watermark_writer=True,network_before_acceptance=0)))
    store = Store(ROOT,packet)
    stopped = threading.Event()
    signal.signal(signal.SIGTERM,lambda *_: stopped.set())
    signal.signal(signal.SIGINT,lambda *_: stopped.set())
    guard_lock = threading.Lock()
    last_guard = [0.0]
    statuses = {}
    statuses_lock = threading.Lock()
    fatal = []

    def guard(history=False):
        now = time.time()
        if stopped.is_set():
            raise Stop('cooperative stop requested')
        if now >= store.get('started')+packet['live_seconds']:
            raise BucketDone('finite 24h live deadline')
        if history and now >= store.get('started')+packet['history_seconds']:
            raise BucketDone('finite 8h history deadline')
        with guard_lock:
            if now-last_guard[0]<5:
                return
            if ROOT.stat().st_dev != registration['volume_st_dev']:
                raise Stop('bound output device identity changed')
            identity = json.loads(Path('/volume-identity.json').read_text())
            if identity != registration['volume_identity']:
                raise Stop('root-owned volume identity changed')
            for path,floor in [(ROOT,packet['volume_reserve_bytes']),
                               (Path('/monitor'),packet['local_reserve_bytes'])]:
                stat = os.statvfs(path)
                if stat.f_bavail*stat.f_frsize < floor or stat.f_favail < packet['inode_reserve']:
                    raise Stop('disk/inode guard')
            health = json.loads(Path('/monitor/discord_monitor.json').read_text())
            age = now-dt.datetime.fromisoformat(health['updated_at']).timestamp()
            if health.get('status')!='pass' or health.get('blocked_checks') or not 0<=age<=180:
                raise Stop('fresh passing Discord monitor required')
            # Include ALL files/partials/db/raw/Parquet/source/evidence, with room
            # reserved for an in-flight response/Arrow part before the next scan.
            used = 0
            for root in (ROOT,Path('/log')):
                for path in root.rglob('*'):
                    try:
                        if path.is_file():
                            used += path.stat().st_blocks*512
                    except FileNotFoundError:
                        # Atomic rename/log rotation; the reserved 64MiB covers
                        # bounded in-flight files until the next guarded scan.
                        continue
            if used + 64*1024**2 > packet['output_bytes']:
                raise Stop('4GiB aggregate output guard including safety buffer')
            last_guard[0] = now

    guard()
    if attempt=='monitor-r5':
        recovery=registration['recovery']
        if (store.get('started')!=recovery['retained_started'] or
                store.get('network_charged')!=recovery['retained_network_charge'] or
                store.db.execute('SELECT count(*) FROM requests').fetchone()[0]!=recovery['request_count']):
            raise Stop('exact monitor recovery accounting changed')
        previous=store.get('ws_durable')
        if previous:
            gap=base_row('nitro_gap','ETH_UNIVERSE',now_ms(),now_ms(),
                         'monitor-r5:resume',digest(recovery),0)
            gap.update(start_received_ms=previous['last_received_ms'],end_received_ms=now_ms(),
                       reason='MONITOR_STOP_TO_RESUME_NO_OBSERVATIONS',missing_interval_not_repaired=True)
            store.commit([gap])
    if attempt=='rfq-overlap-r4':
        recovery = registration['recovery']
        saved = recovery['adopt_rfq_page']
        path = ROOT/'raw'/saved['sha256']
        if (store.get('rfq_history')!=recovery['rfq_history_before']
                or hashlib.sha256(path.read_bytes()).hexdigest()!=saved['sha256']
                or store.get('started')!=recovery['retained_started']
                or store.get('network_charged')!=recovery['retained_network_charge']
                or store.db.execute('SELECT count(*) FROM requests').fetchone()[0]!=1415):
            raise Stop('exact retained RFQ recovery witness changed')
        doc=json.loads(path.read_bytes())
        if doc.get('code')!='0':
            raise Stop('saved RFQ response is not successful')
        after=commit_rfq_history_page(store,doc['data'],saved['received_ms'],saved['sha256'])
        atomic(ROOT/'recovery-rfq-overlap-r4.json',encoded(dict(
            status='RETAINED_RESPONSE_ADOPTED_WITH_ANOMALY',request_id=saved['request_id'],
            source_sha256=saved['sha256'],before=recovery['rfq_history_before'],after=after,
            requests_before_network=1415,network_charge_unchanged=True,raw_deleted=0)))
    # Reuse thirty already SHA-qualified RFQ pages, no re-download or old VPS.
    if not store.get('probe_adopted'):
        prior = Path('/probe')
        report = json.loads((prior/'rfq-extension-report.json').read_text())
        if hashlib.sha256((prior/'rfq-extension-report.json').read_bytes()).hexdigest()!=registration['probe_report_sha256']:
            raise Stop('RFQ seed report changed')
        receipts = [r for r in report['results']['receipts'] if r['label'].startswith('rfq-history-page-')]
        if len(receipts)!=30:
            raise Stop('expected exact thirty qualified seed pages')
        cursor = None
        for receipt in receipts:
            guard(history=True)
            body = (prior/(str(receipt['number']).zfill(3)+'-body')).read_bytes()
            if hashlib.sha256(body).hexdigest()!=receipt['sha256'] or receipt['status']!=200:
                raise Stop('seed page hash/status drift')
            doc = json.loads(body)
            if doc['code']!='0' or not doc['data']:
                raise Stop('seed page not usable')
            next_cursor = rfq_cursor(doc['data'],cursor)
            received = int(dt.datetime.fromisoformat(receipt['at']).timestamp()*1000)
            with store.lock, store.db:
                _,sha = store.persist_raw(body,'adopted-probe')
                store.commit(rfq_rows(doc['data'],received,sha))
            cursor = next_cursor
        store.set('rfq_history',dict(cursor=cursor,status='OLDER_CURSOR_IN_PROGRESS',pages=30,
                    oldest_source_ms=min(int(x['cTime']) for x in doc['data']), adopted_probe_pages=30))
        store.set('probe_adopted',True)

    client = Client(store,guard,stopped)

    def status(name, value):
        with statuses_lock:
            statuses[name] = value

    def run(name, function):
        status(name,dict(status='RUNNING',at_ms=now_ms()))
        try:
            function()
            status(name,dict(status='FINISHED',at_ms=now_ms()))
        except BucketDone as exc:
            status(name,dict(status='BOUNDED_STOP_CHECKPOINT_RETAINED',reason=str(exc),at_ms=now_ms()))
        except BaseException as exc:
            if name=='rfq_history' and isinstance(exc,RfqBoundary):
                status(name,dict(status='SOURCE_CURSOR_BLOCKED_NOT_EOF',reason=str(exc),at_ms=now_ms()))
                return
            if name=='free_sample' and isinstance(exc,Stop) and str(exc) in {
                    'sample snapshot levels out of order/duplicate','sample exceeds observed L5 profile','crossed sampled snapshot'}:
                # A separate provider's ambiguous archive cannot qualify its
                # replay, but does not invalidate independent OKX API feeds.
                status(name,dict(status='SOURCE_QUALIFICATION_BLOCKED_RAW_RETAINED',reason=str(exc),at_ms=now_ms()))
                return
            if stopped.is_set() and isinstance(exc,Stop) and str(exc) in {'cooperative stop requested','stop requested'}:
                status(name,dict(status='COOPERATIVE_STOP_CHECKPOINT_RETAINED',at_ms=now_ms()))
                return
            status(name,dict(status='STOPPED_RETAINED',reason=type(exc).__name__+': '+str(exc)[:500],at_ms=now_ms()))
            with statuses_lock:
                fatal.append(name+': '+type(exc).__name__+': '+str(exc)[:500])
            stopped.set()
            traceback.print_exc()

    def ws_capture():
        while not store.get('live_spreads'):
            guard()
            if stopped.wait(.5):
                return
        while not stopped.is_set():
            guard()
            if store.get('ws_connections')>=packet['ws_connections']:
                raise BucketDone('bounded WS connection allowance consumed')
            ids = store.get('live_spreads')
            if not ids or len(ids)>100:
                raise Stop('bounded as-of ETH WS universe required')
            channels = ['sprd-books5','sprd-public-trades']
            arguments = [dict(channel=ch,sprdId=i) for i in ids for ch in channels]
            wanted = {(arg['channel'],arg['sprdId']) for arg in arguments}
            ack = set()
            connection = str(store.get('ws_connections')+1)
            # Upgrade attempts share the public GET rate/cumulative live ledger.
            reqid = None
            while reqid is None:
                guard()
                reqid = store.reserve_request('live',dict(ws='public_business_upgrade'))
                if reqid is None and stopped.wait(.1):
                    return
            store.set('ws_connections',int(connection))
            ws = PublicWS(store.charge,cap=packet['ws_frame_bytes'])
            started = now_ms()
            buffer, size = [], 0

            def flush():
                nonlocal buffer,size
                if not buffer:
                    return
                raw = b''.join(encoded(x)+b'\n' for x in buffer)
                with store.lock,store.db:
                    _,sha = store.persist_raw(raw,'ws-journal-segment')
                    for index,item in enumerate(buffer):
                        payload = item['message']
                        frame_sha = hashlib.sha256(payload.encode()).hexdigest()
                        message = json.loads(payload)
                        rows = book_rows(message,item['received_ms'],frame_sha,connection)
                        for row in rows:
                            row.update(source_sha256=sha,source_frame_sha256=frame_sha,
                                       journal_message_offset=index)
                        store.commit(rows)
                    store.set('ws_durable',dict(connection_id=connection,segment_sha256=sha,
                                               last_received_ms=buffer[-1]['received_ms']))
                buffer,size=[],0

            last_flush = last_ping = last_received = time.time()
            gap_reason = None
            try:
                ws.connect()
                store.settle_request(reqid,b'',101)  # handshake bytes charged separately by WS
                ws.send(encoded(dict(op='subscribe',args=arguments)))
                store.set('ws_connection',dict(connection_id=connection,status='SUBSCRIBING',started_ms=started,
                                               snapshot_after_gap_does_not_restore_missing_history=True))
                while not stopped.is_set():
                    guard()
                    if time.time()-last_flush>=1 or size>=2*1024**2:
                        flush()
                        last_flush=time.time()
                    if time.time()-last_ping>=20:
                        ws.send('ping')
                        last_ping=time.time()
                    if time.time()-last_received>45:
                        raise ConnectionError('public WS pong/data timeout')
                    if store.get('live_spreads')!=ids:
                        raise ConnectionError('as-of universe changed: resubscribe with explicit capture gap')
                    try:
                        body=ws.receive()
                    except Idle:
                        if wanted-ack and now_ms()-started>30000:
                            raise ConnectionError('WS subscriptions not all acknowledged in 30s')
                        continue
                    last_received=time.time()
                    if body is None or body=='pong':
                        continue
                    message=json.loads(body)
                    if message.get('event')=='error':
                        raise Stop('public WS subscription rejected: '+str(message.get('code')))
                    arg=message.get('arg',{})
                    key=(arg.get('channel'),arg.get('sprdId'))
                    if key not in wanted:
                        raise Stop('unexpected public WS scope')
                    if message.get('event')=='subscribe':
                        ack.add(key)
                        if ack==wanted:
                            store.set('ws_connection',dict(connection_id=connection,status='ALL_SUBSCRIBED',
                                      channels=len(ack),spreads=len(ids),started_ms=started))
                        continue
                    # Validate before journal admission; unparseable transport is
                    # retained separately by the error boundary below, never skipped.
                    try:
                        book_rows(message,now_ms(),hashlib.sha256(body.encode()).hexdigest(),connection)
                    except BaseException:
                        with store.lock,store.db:
                            store.persist_raw(body.encode(),'ws-rejected-retained')
                        raise
                    buffer.append(dict(message=body,received_ms=now_ms()))
                    size+=len(body.encode())+128
            except (OSError,ConnectionError) as exc:
                gap_reason=type(exc).__name__+': '+str(exc)[:300]
            finally:
                ws.close()
                flush()
                gap=base_row('nitro_gap','ETH_UNIVERSE',now_ms(),now_ms(),
                             'connection:'+connection+':end',digest(dict(connection=connection,started=started)),0)
                gap.update(connection_id=connection,start_received_ms=started,
                           last_received_ms=int(last_received*1000),reason=gap_reason or 'STOP_OR_ERROR',
                           missing_interval_not_repaired=True)
                store.commit([gap])
                store.set('ws_connection',dict(connection_id=connection,status='CLOSED',reason=gap_reason,
                           at_ms=now_ms(),last_received_ms=int(last_received*1000)))
            if not stopped.is_set():
                stopped.wait(min(60,2**min(int(connection),5)))

    threads=[threading.Thread(target=run,args=(name,fn),daemon=True) for name,fn in [
        ('rfq_history',lambda:history_rfq(client,store,guard,stopped)),
        ('candle_history',lambda:history_candles(client,store,guard,stopped)),
        ('live_rest',lambda:live_rest(client,store,guard,stopped)),
        ('native_ws',ws_capture),
        ('free_sample',lambda:adopt_samples(store,Path('/probe'),registration,guard))]]
    for t in threads:
        t.start()
    last_report=0
    last_force=time.time()
    # Drain a fixed backlog watermark, including sparse per-day RFQ groups.
    # Do not force every newly-arriving live row into its own tiny file.
    with store.lock:
        drain_through_id=store.db.execute('SELECT coalesce(max(id),0) FROM records').fetchone()[0]
    final_status='FINISHED_FINITE_PILOT_CANDIDATES_ONLY'
    try:
        while not stopped.is_set() and any(t.is_alive() for t in threads):
            guard()
            # Incremental materialization is bounded and shares the same CPU/RAM
            # envelope, not an extra heavyweight full-chain scan or build.
            if drain_through_id is None and time.time()-last_force>=300:
                with store.lock:
                    drain_through_id=store.db.execute('SELECT coalesce(max(id),0) FROM records').fetchone()[0]
                last_force=time.time()
            for _ in range(8):
                if drain_through_id is not None:
                    if compact_once(store,guard,force=True,through_id=drain_through_id):
                        continue
                    drain_through_id=None
                    emit(dict(event='BACKLOG_WATERMARK_DRAINED',at_ms=now_ms()))
                if not compact_once(store,guard):
                    break
            if time.time()-last_report>=15:
                with statuses_lock:
                    status_copy=dict(statuses)
                with store.lock:
                    pending_count=store.db.execute('SELECT count(*) FROM records WHERE part IS NULL').fetchone()[0]
                progress=dict(status='RUNNING',updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                    groups=status_copy,**store.summary(),rfq_history=store.get('rfq_history'),
                    primary_candle=store.get('candles_history:'+packet['primary_spread']+':1m'),
                    ws=store.get('ws_connection'),started_at_ms=int(store.get('started')*1000),
                    materialization_drain_through_id=drain_through_id,
                    remaining_unmaterialized=pending_count,
                    history_deadline_ms=int((store.get('started')+packet['history_seconds'])*1000),
                    live_deadline_ms=int((store.get('started')+packet['live_seconds'])*1000),
                    raw_deleted=0,canonical_released=False)
                atomic(ROOT/'progress.json',encoded(progress))
                emit(progress)
                last_report=time.time()
            stopped.wait(1)
    except BucketDone as exc:
        final_status='FINITE_DEADLINE_CHECKPOINT_RETAINED'
        print(str(exc),flush=True)
    except BaseException as exc:
        fatal.append(type(exc).__name__+': '+str(exc)[:500])
        final_status='STOPPED_RETAINED'
        traceback.print_exc()
    finally:
        stopped.set()
        for t in threads:
            t.join(timeout=25)
        # Do not start a new write/compaction after deadline or failed health.
        # All pending validated SQLite/raw inputs are retained for finite resume.
        with statuses_lock:
            group_copy=dict(statuses)
        final=dict(status='STOPPED_RETAINED' if fatal else final_status,
                   updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),errors=fatal,
                   groups=group_copy,**store.summary(),rfq_history=store.get('rfq_history'),
                   ws=store.get('ws_connection'),raw_deleted=0,canonical_released=False,
                   remaining_unmaterialized=store.db.execute('SELECT count(*) FROM records WHERE part IS NULL').fetchone()[0])
        atomic(ROOT/'progress.json',encoded(final))
        atomic(ROOT/'result.json',encoded(final))
        emit(final)
    if fatal:
        raise SystemExit(1)


if __name__=='__main__':
    main()
