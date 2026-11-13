"""V02-R: listing-conflict isolation, not relaxed normalization or publication.

Only a wholly retained pending daily page can quarantine its whole series.
Every other validation error remains fatal. No cursor or journal row is changed
by this adapter, and no quarantined page becomes trusted market data.
"""
import hashlib
import json
from pathlib import Path
import time

from .catalog import QualificationError, epoch_ms, exact_decimal
from .client import decode_envelope, public_get
from .history_ingest import exclusive_file
from .numeric_archive import atomic_json, sha
from .venue_bars import DAY, require
from .venue_journal import Request, encoded
from tools.okx_venue_v02_worker import Transport

MIB=1024**2
OLD_BUDGET=dict(attempts=336,response_bytes=3968850,unknown_reserved_bytes=0)
PENDING='e203ddf3196808b69827a701636074938c6d98d263e7708b7e0797c2a7f9e9f3'
PINS={
    'registration.json':'ff28f5e204119215f7fad035b5e6479b8a3d1ac90939282d534ceef4a27e0c60',
    'result.json':'debc19d2e9a50c73982ea21c224c0e88a749f6373556eb26d3dd30d63c867366',
    'budget.json':'7d9313908bdaf46ffe4f1e7eff7b83aeac8cee4aab16d4e30a3ec2ff37a51d7d',
    'inventory.json':'772efb575c3226211921f62a8287df4c633b645b0dd59f2b1ad5c7896a4f09df',
    'source.zip':'1ca8e184de400817f0307fe498b93122a2a8fc60e0ef5f076e6afa78e01ce0c0',
    'journal/journal.sqlite':'4939a5f56476d4749f5104c5083bc39591807f9f6bf00677531ea3a2974f72cd',
    'responses/00336.json':'1c18f774c1f26b41813210316d7d5154328f7a1a455f92655fd09a5a0555f330',
    'responses/00336.body.json':'e330270b41406e758b37f879c6433a805360ccc759d3fef8ee4618604642ae6e',
    f'journal/{PENDING}/page-000000.json':'2c9ba914160d2e17c774134dd9e1387298933a107e26952ada1eb984796a2d8e',
}
DEADLINE=1794573820.7070596
PRIOR_CPU=120
NEW_PREP_CPU=60  # Debited WITHIN the approved 1680 remaining, not added to it.
AUDIT_READ_CAP=128*MIB
PREVIOUS_READ_DEBIT=32*MIB  # Conservative diagnostics + final host pin reads.


def verify_inputs(root):
    total=0
    for name,expected in PINS.items():
        path=root/name
        require(not path.is_symlink() and path.stat().st_size<=16*MIB,'V02R_SAFE_PIN_INPUT')
        total+=path.stat().st_size
        require(sha(path)==expected,'V02R_INPUT_PIN_DRIFT:'+name)
    require(json.loads((root/'budget.json').read_bytes())==OLD_BUDGET,'V02R_OLD_COSTS')
    registration=json.loads((root/'registration.json').read_bytes())
    require(registration['deadline_epoch']==DEADLINE,'V02R_ORIGINAL_DEADLINE')
    wal=root/'journal/journal.sqlite-wal'
    require(not wal.exists() or (not wal.is_symlink() and wal.stat().st_size==0),'V02R_UNSETTLED_WAL')
    return total


def inventory_bindings(inventory,journal):
    """Reuse exact frozen requests; do not discover or insert a new window."""
    work=[Request(**item) for item in inventory['requests']]
    bindings=[]
    for request in work:
        request.params()
        canonical=encoded(request.__dict__).decode()
        binding=hashlib.sha256(canonical.encode()).hexdigest()
        state=journal.state(binding)
        require(state['request']==canonical and state['series']==encoded(
            [request.kind,request.instrument['inst_id']]).decode(),'V02R_FROZEN_WINDOW_DRIFT')
        bindings.append((request,binding))
    require(len({b for _,b in bindings})==len(bindings)==journal.db.execute(
        'SELECT COUNT(*) FROM windows').fetchone()[0],'V02R_EXACT_WINDOW_SET')
    return bindings


def quarantine_listing(journal,binding,output):
    """Inspect ALL rows; isolate ONLY a proven pre-listing conflict.

    Even a page whose first row is pre-listing must fail globally if another
    row has invalid OHLC, expiry, precision, schema or pagination. Decimal
    representability is checked for rejected rows too; no relaxed row is
    emitted, normalized into a part, or allowed to advance a cursor.
    """
    import pyarrow as pa
    journal.guard();state=journal.state(binding)
    request=Request(**json.loads(state['request']));raw_path=journal.pending_path(binding)
    require(request.kind=='daily' and request.instrument['listed_ms'] is not None,
        'V02R_ONLY_DAILY_LISTING_CONFLICT')
    require(not raw_path.is_symlink() and raw_path.stat().st_size<=4*MIB,'V02R_SAFE_PENDING')
    raw=raw_path.read_bytes();raw_sha=hashlib.sha256(raw).hexdigest()
    pending=journal.db.execute('SELECT * FROM pending WHERE binding=?',(binding,)).fetchone()
    require(pending is not None and tuple(pending)==(binding,state['pages'],raw_sha),'V02R_PENDING_AUTHORITY')
    doc=json.loads(raw)
    require(doc['binding']==binding and doc['cursor']==state['cursor'],'V02R_PENDING_CURSOR')
    response=doc['response'].encode();source=hashlib.sha256(response).hexdigest()
    data=decode_envelope(response);require(0<len(data)<=300,'V02R_QUARANTINE_PAGE_CAP')
    stamps=[];conflicts=[]
    for original in data:
        try:
            request.normalize(original,observed_ms=doc['observed_at_ms'],source_sha256=source)
        except QualificationError as exc:
            if str(exc)!='OKX_PRE_LISTING_ROW':raise
            # Normalizer has already checked shape, UTC closure, OHLC and
            # nonnegative units. Finish expiry/Arrow validation without ever
            # constructing or storing a gate-bypassed normalized market row.
            stamp=epoch_ms(original[0]);expiry=request.instrument['expiry_ms']
            require(expiry is None or stamp<expiry,'OKX_POST_EXPIRY_ROW')
            require(stamp+DAY<=request.instrument['listed_ms'],'V02R_NOT_A_LISTING_WITNESS')
            conflicts.append(stamp)
        if original[-1]=='1':
            for index,value in enumerate(original[1:8]):
                pa.scalar(exact_decimal(value),type=pa.decimal128(38,18 if index<4 else 24))
        stamps.append(epoch_ms(original[0]))
    upper=int(state['cursor']) if state['cursor'] is not None else request.end_ms
    require(len(stamps)==len(set(stamps)),'VENUE_DUPLICATE_WITHIN_PAGE')
    require(min(stamps)<upper and max(stamps)<=upper,'VENUE_PAGINATION_NO_STRICT_OLDER_PROGRESS')
    require(conflicts,'V02R_NO_PROVEN_LISTING_CONFLICT')
    evidence=dict(status='QUARANTINED_WHOLE_SERIES_SOURCE_LISTING_CONFLICT',binding=binding,
        series=state['series'],request=json.loads(state['request']),cursor_unchanged=state['cursor'],
        committed_pages_unchanged=state['pages'],pending_ordinal=state['pages'],
        raw_path=raw_path.relative_to(journal.root).as_posix(),raw_sha256=raw_sha,
        source_response_sha256=source,source_rows=len(data),conflicting_rows=len(conflicts),
        first_conflict_ms=min(conflicts),last_conflict_ms=max(conflicts),
        listed_ms=request.instrument['listed_ms'],consumer_released=False,cursor_advanced=False)
    output.mkdir(exist_ok=True)
    exclusive_file(output/(binding+'.json'),encoded(evidence))
    require(journal.state(binding)==state,'V02R_QUARANTINE_CHANGED_CURSOR')
    return evidence


def retained_or_ingest(journal,binding,output,*,raw=None,observed_ms=None):
    try:
        result=journal.recover(binding) if raw is None else journal.ingest(binding,raw,observed_ms=observed_ms)
        return result,None
    except QualificationError as exc:
        if str(exc)!='OKX_PRE_LISTING_ROW':raise
        return None,quarantine_listing(journal,binding,output)


class ResumeTransport(Transport):
    """New receipts; inherited cumulative costs and spacing, no registry GET."""
    def __init__(self,root,guard,*,prior,get=public_get,clock=time.monotonic,sleep=time.sleep):
        require(prior==OLD_BUDGET,'V02R_EXACT_SETTLED_NETWORK_DEBIT')
        require(not (root/'budget.json').exists(),'V02R_ONE_USE_TRANSPORT')
        self.root,self.guard,self.get,self.clock,self.sleep=root,guard,get,clock,sleep
        self.state=dict(prior);self.allowed={};self.last=clock()
        (root/'responses').mkdir()
        atomic_json(root/'budget.json',self.state)

    def fetch(self,path,params):
        require(path!='/api/v5/public/instruments','V02R_NO_REGISTRY_REFRESH')
        return super().fetch(path,params)
