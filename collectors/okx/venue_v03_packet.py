"""Owner-approved independent finite V03 packet; constants are NOT a launcher."""
GIB=1024**3
MIB=1024**2
CAPS=dict(cpus=2,memory_bytes=2*GIB,swap_bytes=0,pids=128,
    wall_seconds=14400,cpu_seconds=7200,attempts=600,spacing_seconds=1.01,
    response_bytes=4*GIB,output_bytes=12*GIB,read_bytes=16*GIB,
    page_response_bytes=2*MIB,archive_response_bytes=512*MIB)
PREP_DEBIT=240  # Includes all finite source fixtures, controller/bootstrap and diagnostic work.
PREP_READ_DEBIT=1024**3  # Conservative source/fixture/bootstrap read+decode debit, never renewed.
MANIFEST='4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8'
IDENTITY_SHA='66ea640e5ed5d24a611fec1997b2191f9ef375066f3e6edc1db3296eb50edfbc'
BOOT='256e89c6-ea8a-4619-bcf8-52181dd05cd5'
START_MS=1688169600000  # 2023-07-01T00:00:00Z, requested floor NOT coverage.
END_MS=1794441600000  # 2026-11-12T00:00:00Z; archive dates through 11Nov (T+2).
APPROVAL='PRIMUS_HMD_OKX_V03_20261113_APPROVED'


def check_budget(*,now,deadline,cpu,reads,output):
    from .venue_bars import require
    require(0<=cpu<CAPS['cpu_seconds']-10,'V03_TOTAL_CPU_CAP')
    require(now<deadline-20,'V03_WALL_CAP')
    require(0<=reads<=CAPS['read_bytes'],'V03_READ_DECODE_CAP')
    require(0<=output<=CAPS['output_bytes'],'V03_ALL_OUTPUT_CAP')


def overlap_compare(samples,native,instrument,*,observed_ms,source_sha256):
    """Exact bounded archived/REST intersection; empty overlap is NOT proof."""
    from .venue_bars import normalize_candle,require
    require(isinstance(samples,list) and 0<len(samples)<=10 and len(native)<=100,
            'V03_BOUNDED_NATIVE_OVERLAP')
    index={}
    for values in native:
        row=normalize_candle(values,instrument,interval='1m',observed_ms=observed_ms,
                             source_sha256=source_sha256)
        if row is None:continue
        require(row['time'] not in index,'V03_DUPLICATE_REST_TIME');index[row['time']]=row
    keys=('time','symbol','open','high','low','close','volume','quote_volume','volume_native','volume_ccy')
    checked=0
    for sample in samples:
        sample=normalize_candle(sample['native_candle'],instrument,interval='1m',
            observed_ms=observed_ms,source_sha256=source_sha256) if 'native_candle' in sample else sample
        row=index.get(sample['time'])
        if row is None:continue
        from decimal import Decimal
        require(all((Decimal(str(sample[k]))==row[k] if k not in {'time','symbol'} else sample[k]==row[k])
                    for k in keys),'V03_NATIVE_ARCHIVE_VALUE_MISMATCH')
        checked+=1
    require(checked>=min(3,len(samples)),'V03_NATIVE_OVERLAP_NOT_PROVEN')
    return dict(status='EXACT_NATIVE_REST_OVERLAP_PASS',matched=checked,fields=list(keys),
                source_sha256=source_sha256,full_history_verified=False)
