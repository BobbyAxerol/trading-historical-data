"""N04 JSON wire adapter: shared reservation -> raw fsync -> settlement.

Not an executable updater or an N04 grant. The commissioning/ongoing caller
must hold the project leases and enforce its phase CPU/wall/IO/output limits,
monitor and immutable publication inputs. There is NO retry/sleep loop here.
Unknown responses remain fully reserved and block subsequent network work.
The caller must recover its HistoryJournal pending page BEFORE invoking get.
"""
import hashlib
from decimal import Decimal,ROUND_CEILING
import math
import os
from pathlib import Path
from urllib.parse import urlencode

from collectors.okx.catalog import strict_json
from collectors.okx.client import SourceError, decode_envelope, public_get
from collectors.okx.core_history import PATHS, validate_request as history_request
from collectors.okx.history_ingest import encoded
from collectors.okx.liquidity_pilot.liquidity import validate_request as liquidity_request, spread_id
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sync_dir
from tools.okx_overnight.n04_budget import costs, identifier
from tools.okx_overnight.n04_plan import REST_SCOPE

MAX_RESPONSE=2*1024**2


def digest(value):return hashlib.sha256(encoded(value)).hexdigest()


def validate(path,params,*,catalogue,spreads):
    """Only exact ETH scope; archive catalogue comes from durable day plan."""
    require(type(path) is str and type(params) is dict,'N04_PUBLIC_JSON_REQUEST')
    require(type(catalogue) is tuple and type(spreads) is tuple and len(spreads)<=4096
        and len(set(spreads))==len(spreads),'N04_FROZEN_CATALOGUE_AND_RELEASED_SPREADS')
    for value in spreads:spread_id(value)
    if path in PATHS.values():
        history_request(path,params)
        kind=next(kind for kind,value in PATHS.items() if value==path)
        identity=params.get('ccy' if kind=='borrow' else 'instId')
        require((kind,identity) in REST_SCOPE and (kind not in {'bars','index','mark'}
            or params.get('bar')=='1m'),'N04_ETH_ONLY_ELEVEN_REST_SERIES')
    elif any(type(item) is dict and item.get('path')==path and item.get('params')==params
            for item in catalogue):
        # Caller derives these exact descriptors from DailyLedger.archive_plan;
        # still validate native syntax rather than trusting an arbitrary map.
        from collectors.okx.catalog import CATALOG_PATH,validate_catalog_request
        require(path==CATALOG_PATH and len(catalogue)<=8,'N04_EXACT_ARCHIVE_CATALOGUE_PLAN')
        validate_catalog_request(params)
        scope=params.get('instIdList',params.get('instFamilyList'))
        from tools.okx_overnight.n04_plan import ARCHIVE_SCOPE
        require((params['module'],params['instType'],scope) in ARCHIVE_SCOPE
            and params['begin']==params['end'],'N04_ONE_ETH_NONBOOK_DAY_ONLY')
    else:
        liquidity_request(path,params)
        require(path=='/api/v5/rfq/public-trades' or path in {
            '/api/v5/market/sprd-history-candles','/api/v5/market/sprd-candles',
            '/api/v5/sprd/public-trades'} and params.get('sprdId') in spreads
            and params.get('bar','1m')=='1m','N04_RELEASED_ETH_LIQUIDITY_ONLY')


def exclusive(path,raw):
    """No replacement, no partial overwrite; retain failed evidence."""
    flags=os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW
    fd=os.open(path,flags,0o600)
    with os.fdopen(fd,'wb') as stream:
        stream.write(raw);stream.flush();os.fsync(stream.fileno())
    sync_dir(Path(path).parent)


def checked_json(path,maximum):
    path=Path(path)
    require(path.resolve()==path and not path.is_symlink() and path.is_file()
        and 0<path.stat().st_size<=maximum,'N04_BOUNDED_PHYSICAL_WIRE_EVIDENCE')
    return strict_json(path.read_bytes())


def response_backoff(received,raw):
    """Sanitized bounded cooldown evidence; no sleep/retry or financial parsing."""
    status=received.get('http_status');retry=received.get('retry_after_seconds')
    require(type(status) is int and 100<=status<=599 and type(retry) in (int,float,Decimal)
        and len(str(retry))<=128,'N04_RECOVERY_HTTP_STATUS_AND_RETRY_AFTER')
    delay=Decimal(str(retry))
    require(delay.is_finite() and 0<=delay<=86400,'N04_RECOVERY_HTTP_STATUS_AND_RETRY_AFTER')
    reason='HTTP_429' if status==429 else 'HTTP_5XX' if status>=500 else None
    if status==200:
        try:body=strict_json(raw)
        except (ValueError,UnicodeError):body=None
        if isinstance(body,dict) and isinstance(body.get('code'),str) and body['code'] in {'50011','50040'}:
            reason='BUSINESS_'+body['code']
    if reason is None:return None
    require(type(received.get('observed_at_ms')) is int,'N04_BACKOFF_EXACT_OBSERVATION')
    milliseconds=max(1000,int((delay*1000).to_integral_value(rounding=ROUND_CEILING)))
    return dict(observed_ms=received['observed_at_ms'],until_ms=received['observed_at_ms']+milliseconds,
        reason=reason)


class JsonWire:
    """Injected native transport, guard, clock and measured growth; no defaults.

    guard receives the response reservation BEFORE every GET, then zero at
    return. A commissioning caller must ALSO debit these GETs in its immutable
    finite phase meter, not substitute this shared daily ledger for that cap.
    Passing a different logical item cannot evade the two-attempt rule: the
    item is always derived from path+params, never supplied by the caller.
    """
    def __init__(self,*,ledger,root,cycle,clock_ms,guard,growth,catalogue=(),spreads=(),transport=public_get):
        self.ledger=ledger;self.root=Path(root);self.cycle=identifier(cycle)
        require(self.root.is_absolute() and self.root.resolve()==self.root and self.root.is_dir(),
            'N04_EXISTING_APPROVED_PHYSICAL_WIRE_ROOT')
        self.clock_ms=clock_ms;self.guard=guard;self.growth=growth
        self.catalogue=catalogue;self.spreads=spreads;self.transport=transport

    def _validate(self,path,params):
        """Keep the legacy scope closed; explicit profiles override one hook."""
        validate(path,params,catalogue=self.catalogue,spreads=self.spreads)

    def _max_response(self,path,params):
        """Legacy exact bound; explicit qualified profiles may only narrow it."""
        return MAX_RESPONSE

    def _response_bound(self,path,params):
        value=self._max_response(path,params)
        require(type(value) is int and 0<value<=MAX_RESPONSE,
            'N04_EXACT_FORWARD_RESPONSE_BOUND_NO_LEGACY_INCREASE')
        return value

    def _transport_response(self,url,maximum):
        """Legacy transport unchanged; qualified profiles may narrow wall."""
        return self.transport(url,10,maximum)

    def get(self,path,params):
        self._validate(path,params)
        maximum=self._response_bound(path,params)
        self.guard(maximum+1)
        reservation=self.ledger.reserve(kind='get',cycle=self.cycle,item=digest([path,params]),
            limits=costs(requests=1,response_bytes=maximum+1),now_ms=self.clock_ms())
        token=reservation['token'];folder=self.root/token;folder.mkdir(mode=0o700);sync_dir(self.root)
        request=dict(schema='N04_PUBLIC_WIRE_ATTEMPT_V1',token=token,cycle=self.cycle,
            path=path,params=dict(params),reservation=reservation)
        exclusive(folder/'request.json',encoded(request))
        # No raw URL (catalogue can contain signed locators) or transport error
        # text is copied into errors/logs. Native response bytes remain private.
        try:
            self.guard(0)
            raw,headers=self._transport_response('https://openapi.okx.com'+path+'?'+urlencode(sorted(params.items())),maximum)
            require(type(raw) is bytes and len(raw)<=maximum and type(headers) is dict,
                'N04_BOUNDED_NATIVE_RESPONSE')
            status=headers.get('http_status')
            require(type(status) is int and 100<=status<=599,'N04_EXACT_HTTP_STATUS')
            retry=headers.get('retry_after',0)
            require(type(retry) in {int,float} and math.isfinite(retry) and 0<=retry<=86400,
                'N04_BOUNDED_NATIVE_RETRY_AFTER')
            exclusive(folder/'response.bin',raw)
            received=dict(schema='N04_FSYNCED_NATIVE_RESPONSE_V1',request_sha256=digest(request),
                response_sha256=hashlib.sha256(raw).hexdigest(),bytes=len(raw),
                http_status=status,retry_after_seconds=retry,observed_at_ms=self.clock_ms())
            exclusive(folder/'received.json',encoded(received))
        except BaseException:
            # Incomplete evidence cannot establish bytes actually received.
            # Preserve full reservation; no auto-refund/retry or fabricated0.
            if not (folder/'failure.json').exists():
                exclusive(folder/'failure.json',encoded(dict(status='UNKNOWN_RESPONSE_FULL_RESERVATION_RETAINED',token=token)))
            raise
        self.recover(token)
        self.guard(0)
        if status!=200:
            raise SourceError('HTTP_'+str(status),retryable=status==429 or status>=500,retry_after=retry)
        rows=decode_envelope(raw)  # malformed/business errors still cost bytes/GET
        return dict(rows=rows,raw=raw,receipt=received,token=token,
            status='RAW_DURABLE_NOT_COVERAGE_OR_CURSOR_ACCEPTANCE')

    def recover(self,token):
        """Only complete fsynced response evidence settles a pending attempt."""
        identifier(token);self.guard(0);folder=self.root/token
        request=checked_json(folder/'request.json',64*1024)
        require(request.get('schema')=='N04_PUBLIC_WIRE_ATTEMPT_V1' and request.get('token')==token
            and request.get('cycle')==self.cycle,'N04_EXACT_WIRE_RECOVERY_BINDING')
        self._validate(request['path'],request['params'])
        maximum=self._response_bound(request['path'],request['params'])
        record=self.ledger.db.execute('SELECT * FROM reservations WHERE id=?',(token,)).fetchone()
        require(record is not None and record['kind']=='get' and record['cycle']==self.cycle
            and record['item']==digest([request['path'],request['params']])
            and request['reservation']['limits']==strict_json(record['reserved'].encode())
            and request['reservation']['limits']==costs(requests=1,response_bytes=maximum+1)
            and request['reservation']['day']==record['day'],'N04_ORIGINAL_DURABLE_RESERVATION')
        received=checked_json(folder/'received.json',16*1024);raw_path=folder/'response.bin'
        require(raw_path.resolve()==raw_path and not raw_path.is_symlink() and raw_path.is_file()
            and raw_path.stat().st_size<=maximum,'N04_ORIGINAL_BOUNDED_RESPONSE')
        raw=raw_path.read_bytes()
        require(received.get('schema')=='N04_FSYNCED_NATIVE_RESPONSE_V1'
            and received['request_sha256']==digest(request)
            and type(received['bytes']) is int and received['bytes']==len(raw)
            and received['response_sha256']==hashlib.sha256(raw).hexdigest()
            and type(received['observed_at_ms']) is int
            and record['started_ms']<=received['observed_at_ms']<=self.clock_ms(),
            'N04_RECOVERY_RAW_AND_RECEIPT_HASH')
        backoff=response_backoff(received,raw)
        if backoff is not None:
            self.ledger.defer_get(token,**backoff,now_ms=self.clock_ms())
        return self.ledger.settle(token,actual=costs(requests=1,response_bytes=len(raw)),
            growth_bytes=self.growth(),now_ms=self.clock_ms())
