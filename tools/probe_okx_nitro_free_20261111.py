"""One-use, public-only Nitro/RFQ source/disk probe authorized 11 Nov 2026.

Private evidence only: no canonical writer, credentials, releases or checkpoint changes.
Run as Bobby: /usr/bin/python3 -I -B tools/probe_okx_nitro_free_20261111.py
"""
import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import shutil
import signal
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
MIB = 1024 ** 2
UTC = dt.timezone.utc
PACKET = dict(
    authorization='Bobby 2026-11-11: test actual free OKX/Tardis with finite resources',
    max_requests=96, min_request_interval_seconds=1, wall_seconds=600,
    max_download_bytes=64*MIB, max_response_bytes=16*MIB,
    max_expanded_bytes=128*MIB, max_output_bytes=128*MIB,
    cpu_seconds=120, address_space_bytes=512*MIB,
    public_hosts=['www.okx.com', 'api.tardis.dev', 'datasets.tardis.dev'],
    canonical_writes=False, release=False, credentials=False, purchase=False,
    background_worker_changes=False, retries=0,
)


def stamp():
    return dt.datetime.now(UTC).isoformat()


def ms(value):
    return int(dt.datetime.fromisoformat(value).replace(tzinfo=UTC).timestamp()*1000)


def iso(value, unit=1000):
    return dt.datetime.fromtimestamp(int(value)/unit, UTC).isoformat()


def write_json(path, value):
    data = (json.dumps(value, indent=2, sort_keys=True)+'\n').encode()
    if len(data) > 8*MIB:
        raise RuntimeError('metadata cap')
    with path.open('xb') as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())


def guards():
    subprocess.run(['/usr/bin/python3', '-I', '-B', str(REPO/'tools/hmd_volume_guard.py'),
                    '--require-active'], check=True, capture_output=True, timeout=30)
    health = json.loads((RUNTIME/'state/monitoring/discord_monitor.json').read_text())
    age = (dt.datetime.now(UTC)-dt.datetime.fromisoformat(health['updated_at'])).total_seconds()
    if health.get('status') != 'pass' or health.get('blocked_checks') or not 0 <= age <= 180:
        raise RuntimeError('monitor not fresh/pass')


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Probe:
    def __init__(self):
        self.start = time.monotonic()
        self.last = self.start-1
        self.download = self.expanded = self.requests = 0
        self.out = RUNTIME/'state/okx_historical/phase_rfq_nitro_probe'/dt.datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')
        self.out.mkdir(parents=True, mode=0o700, exist_ok=False)
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        self.results = dict(started_at=stamp(), packet=PACKET, receipts=[], samples=[], observations={})
        write_json(self.out/'packet.json', dict(packet=PACKET,
            source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            git_head=subprocess.check_output(['git','-C',str(REPO),'rev-parse','HEAD'],text=True).strip(),
            dirty_source=True, scope='private source qualification, not a consumer release'))
        print(json.dumps(dict(event='START', evidence=str(self.out), packet=PACKET)), flush=True)

    def get(self, url, label, cap=4*MIB):
        for redirect in range(3):
            parsed = urllib.parse.urlsplit(url)
            if parsed.scheme != 'https' or parsed.hostname not in PACKET['public_hosts'] or parsed.username:
                raise RuntimeError('public host allowlist')
            if self.requests >= PACKET['max_requests'] or time.monotonic()-self.start > 580:
                raise RuntimeError('finite request/wall budget exhausted')
            guards()
            time.sleep(max(0, 1-(time.monotonic()-self.last)))
            self.last = time.monotonic()
            self.requests += 1
            receipt = dict(number=self.requests, label=label, url=url, at=stamp())
            write_json(self.out/f'{self.requests:03}-request.json', receipt)
            body = b''
            response = None
            try:
                request = urllib.request.Request(url, headers={'User-Agent':'Primus-HMD-public-source-probe/1', 'Accept-Encoding':'identity'})
                try:
                    response = self.opener.open(request, timeout=12)
                except urllib.error.HTTPError as exc:
                    response = exc
                receipt['status'] = response.status
                receipt['headers'] = {k:v for k,v in response.headers.items()
                    if k.lower() in {'content-length','content-type','etag','x-md5','x-amz-meta-md5','content-range','location'}}
                if response.status in {301,302,303,307,308}:
                    url = urllib.parse.urljoin(url, response.headers['Location'])
                    receipt['redirect'] = True
                else:
                    data = bytearray()
                    remaining = min(cap, PACKET['max_download_bytes']-self.download)
                    while True:
                        chunk = response.read(min(65536, remaining-len(data)+1))
                        self.download += len(chunk)
                        if len(data)+len(chunk) > remaining:
                            raise RuntimeError('download/response cap')
                        if not chunk:
                            break
                        data.extend(chunk)
                    body = bytes(data)
                    receipt.update(bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
                    with (self.out/f'{self.requests:03}-body').open('xb') as handle:
                        handle.write(body)
                        handle.flush()
                        os.fsync(handle.fileno())
            except (OSError, TimeoutError, urllib.error.URLError) as exc:
                receipt['error'] = type(exc).__name__+': '+str(exc)[:200]
            finally:
                if response is not None:
                    response.close()
                self.results['receipts'].append(receipt)
                write_json(self.out/f'{self.requests:03}-receipt.json', receipt)
                print(json.dumps(receipt), flush=True)
            if not receipt.get('redirect'):
                return receipt, body
        raise RuntimeError('redirect cap')

    def api(self, path, query, label):
        receipt, body = self.get('https://www.okx.com'+path+'?'+urllib.parse.urlencode(query), label)
        try:
            data = json.loads(body)
        except (ValueError, UnicodeError):
            return receipt, None
        self.results['observations'][label] = data
        return receipt, data

    def floor(self, symbol, bar):
        # Monotone existence search brackets the first retrievable bar to one UTC day.
        # It is not a continuity audit or proof of every expired spread's coverage.
        day0 = ms('2022-01-01')//86400000
        day1 = ms('2026-11-11')//86400000
        hits = []
        for index in range(14):
            if index == 0:
                day = day0
            elif index == 1:
                day = day1
            elif day1-day0 <= 1:
                break
            else:
                day = (day0+day1)//2
            _, result = self.api('/api/v5/market/sprd-history-candles',
                dict(sprdId=symbol,bar=bar,after=day*86400000,limit=1),f'history-floor-{bar}-{day}')
            if result is None or result.get('code') != '0':
                return dict(status='inconclusive', reason='HTTP/API error, not an empty history', observations=hits)
            rows = result.get('data', [])
            if rows:
                if int(rows[0][0]) >= day*86400000:
                    return dict(status='inconclusive', reason='after cursor was not honored')
                hits.append(dict(after=iso(day*86400000), newest_before=iso(rows[0][0]), row=rows[0]))
            if index == 0 and rows:
                return dict(status='earlier_than_lower_bound',observations=hits)
            if index == 1 and not rows:
                return dict(status='no_current_history',observations=hits)
            if index > 1:
                if rows:
                    day1 = day
                else:
                    day0 = day
        _, result = self.api('/api/v5/market/sprd-history-candles',
            dict(sprdId=symbol,bar=bar,after=day1*86400000,limit=100),f'history-first-day-{bar}')
        rows = result.get('data', []) if result and result.get('code') == '0' else []
        return dict(status='first_day_bracket_only',symbol=symbol,bar=bar,
            empty_before=iso(day0*86400000),nonempty_before=iso(day1*86400000),
            earliest_actual_returned=iso(min(int(row[0]) for row in rows)) if rows else None,
            returned_rows=len(rows), observations=hits,
            caveat='Earliest returned sample is not the exact first minute; no full continuity claim.')

    def sample(self, date, symbol, kind):
        url = 'https://datasets.tardis.dev/v1/okex-spreads/'+kind+'/'+date.replace('-','/')+'/'+urllib.parse.quote(symbol,safe='')+'.csv.gz'
        receipt, body = self.get(url, f'tardis-{kind}-{date}-{symbol}', cap=16*MIB)
        result = dict(date=date,symbol=symbol,kind=kind,request_number=receipt['number'],http_status=receipt.get('status'))
        if receipt.get('status') != 200:
            result['error'] = receipt.get('error',body[:300].decode(errors='replace'))
            self.results['samples'].append(result)
            return
        result['compressed_bytes'] = len(body)
        expected = next((v.strip('"') for k,v in receipt.get('headers',{}).items()
            if k.lower() in {'x-md5','x-amz-meta-md5','etag'} and len(v.strip('"')) == 32),None)
        result['md5_match'] = hashlib.md5(body).hexdigest() == expected if expected else None
        if result['md5_match'] is False:
            raise RuntimeError('sample MD5 mismatch')
        rows = expanded = negatives = snapshot_rows = regressions = 0
        first = last = prev = None
        header = None
        with gzip.GzipFile(fileobj=io.BytesIO(body)) as zipped:
            while True:
                line = zipped.readline(MIB+1)
                self.expanded += len(line)
                expanded += len(line)
                if len(line) > MIB or self.expanded > PACKET['max_expanded_bytes']:
                    raise RuntimeError('expanded/line cap')
                if not line:
                    break
                cells = next(csv.reader([line.decode('utf-8')]))
                if header is None:
                    header = cells
                    continue
                if len(cells) != len(header):
                    raise RuntimeError('CSV column count')
                row = dict(zip(header,cells))
                if row.get('symbol') != symbol:
                    raise RuntimeError('CSV symbol mismatch')
                local = int(row['local_timestamp'])
                if not ms(date)*1000 <= local < (ms(date)+86400000)*1000:
                    raise RuntimeError('local timestamp outside UTC partition')
                regressions += int(prev is not None and local < prev)
                prev = local
                first = local if first is None else min(first,local)
                last = local if last is None else max(last,local)
                negatives += int(row.get('price','').startswith('-'))
                snapshot_rows += int(row.get('is_snapshot') == 'true')
                rows += 1
        result.update(rows=rows, csv_bytes=expanded, columns=header, gzip_crc_pass=True,
            local_timestamp_regressions=regressions, negative_price_rows=negatives,
            snapshot_rows=snapshot_rows, first_local=iso(first,1000000) if first else None,
            last_local=iso(last,1000000) if last else None,
            empty_is_not_coverage=(rows == 0), body_file=f'{receipt["number"]:03}-body')
        self.results['samples'].append(result)
        print(json.dumps(dict(event='SAMPLE',**result)),flush=True)

    def run(self):
        _,live = self.api('/api/v5/sprd/spreads',dict(baseCcy='ETH',state='live'),'okx-live-catalog')
        self.api('/api/v5/sprd/spreads',dict(baseCcy='ETH',state='expired'),'okx-expired-catalog')
        archive = dict(module=4,dateAggrType='daily',begin=ms('2026-11-01'),end=ms('2026-11-01'))
        self.api('/api/v5/public/market-data-history',dict(archive,instType='SPOT',instIdList='ETH-USDT'),'archive-spot-positive-control')
        self.api('/api/v5/public/market-data-history',dict(archive,instType='SPREAD',instFamilyList='ETH-USDT'),'archive-spread-negative-control')
        symbol='ETH-USDT_ETH-USDT-SWAP'
        self.api('/api/v5/sprd/books',dict(sprdId=symbol,sz=5),'okx-current-book')
        self.api('/api/v5/sprd/public-trades',dict(sprdId=symbol),'okx-recent-public-trades')
        self.results['history_floor'] = {bar:self.floor(symbol,bar) for bar in ['1m','1Dutc']}
        self.api('/api/v5/market/sprd-history-candles',dict(sprdId='ETH-USD-SWAP_ETH-USD-250328',bar='1m',after=ms('2025-01-03'),limit=3),'expired-inverse-history-2025')
        receipt, body = self.get('https://api.tardis.dev/v1/exchanges/okex-spreads','tardis-catalog')
        if receipt.get('status') != 200:
            raise RuntimeError('Tardis catalog unavailable')
        catalog = json.loads(body)
        write_json(self.out/'catalog-summary.json',{k:v for k,v in catalog.items() if k not in {'availableSymbols','datasets'}})
        candidates = catalog.get('datasets',{}).get('symbols',catalog.get('availableSymbols',[]))
        day='2026-11-01'
        available = []
        for item in candidates:
            ident=item.get('id','')
            since=item.get('availableSince','9999')[:10]
            until=item.get('availableTo')
            if ident.startswith('ETH-') and since <= day and (not until or until[:10] >= day):
                available.append(ident)
        available = sorted(set(available))
        # Finite universe sample, explicitly report if source catalog exceeds it.
        selected = available[:32]
        self.results['tardis_catalog'] = dict(available_since=catalog.get('availableSince'),
            channels=catalog.get('availableChannels'),all_symbols=len(candidates),
            eth_active_on_sample_day=len(available),selected_symbols=selected,
            universe_truncated=len(available)>len(selected),dataset_keys=list(catalog.get('datasets',{})))
        for ident in selected:
            self.sample(day,ident,'incremental_book_L2')
        for date in ['2024-01-01','2025-01-01']:
            self.sample(date,symbol,'incremental_book_L2')
        for kind in ['book_ticker','trades']:
            self.sample(day,symbol,kind)
        # One non-free-day negative entitlement control: never retry or add credentials.
        self.sample('2026-11-02',symbol,'incremental_book_L2')
        self.api('/api/v5/rfq/public-trades',dict(limit=3),'rfq-public-control')

    def finish(self, error=None):
        sizes=sum(p.stat().st_size for p in self.out.iterdir() if p.is_file())
        if sizes > PACKET['max_output_bytes']:
            error='output cap exceeded'
        self.results.update(finished_at=stamp(), status='complete' if error is None else 'stopped',
            error=error,actual=dict(requests=self.requests,download_bytes=self.download,
            expanded_bytes=self.expanded,retained_bytes_before_report=sizes,
            wall_seconds=time.monotonic()-self.start,cpu_seconds=time.process_time(),
            max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss),
            final_free_bytes=shutil.disk_usage(self.out).free)
        write_json(self.out/'report.json',self.results)
        print(json.dumps(dict(event='FINISH',evidence=str(self.out),actual=self.results['actual'],error=error)),flush=True)


def main():
    if os.getuid() != 1000:
        raise RuntimeError('Bobby only; never run as root')
    if os.sys.argv[1:]:
        raise RuntimeError('no arguments admitted')
    guards()
    os.umask(0o077)
    resource.setrlimit(resource.RLIMIT_AS,(512*MIB,512*MIB))
    resource.setrlimit(resource.RLIMIT_CPU,(120,120))
    resource.setrlimit(resource.RLIMIT_FSIZE,(128*MIB,128*MIB))
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    signal.signal(signal.SIGALRM,lambda *_: (_ for _ in ()).throw(TimeoutError('600s wall cap')))
    signal.alarm(600)
    probe=Probe()
    try:
        probe.run()
    except Exception as exc:
        probe.finish(type(exc).__name__+': '+str(exc)[:500])
        raise
    else:
        probe.finish()


if __name__ == '__main__':
    main()
