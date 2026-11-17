"""Reuse original N04 capture/journals with ORIGINAL retained observations.

N04's generic capture callback receives normalized rows and normally stamps
ingest at current time. For F4, prove exact original wire rows/first receipt
before raw/Parquet/cursor, including raw-pending recovery. Never re-fetch a
known/unknown attempt. No stage launcher, coverage certificate or publication.
"""
import hashlib
import fcntl
import os
import stat

from collectors.okx.catalog import strict_json
from collectors.okx.client import decode_envelope
from collectors.okx.core_history import HistoryRequest,PATHS
from collectors.okx.history_ingest import HistoryJournal,MAX_PAGE_BYTES,encoded
from collectors.okx.incremental_journal import IncrementalNonbookJournal
from collectors.okx.venue_bars import MINUTE,require
from tools.okx_overnight.f_finish_f4_meter import CommissionLedger
from tools.okx_overnight.f_finish_f4_core_window import bounded_window
from tools.okx_overnight.f_finish_f4_pauses import Registry,Series
from tools.okx_overnight.f_finish_f4_revision import retained
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.f_finish_f4_worker import bounded
from tools.okx_overnight.n04_budget import costs,identifier
from tools.okx_overnight.n04_cycle import series_id


class Bridge:
    """Exact original journal + dual wire, no grant or accepted frontier.

    bridge.journal/bridge.wire satisfy original N04 protocols. Finite caller
    freezes request/cycle/deadline/caps and persists all original native/global
    revision stops; complete native/raw/current/wire/public audits still owed.
    """
    def __init__(self,journal,request,*,wire,cycle,guard,charge):
        require(type(request) is HistoryRequest and type(wire) is VenueWire
            and type(wire.ledger) is CommissionLedger and type(wire.pauses) is Registry
            and wire.pauses.db is wire.ledger.db and wire.cycle==cycle
            and callable(guard) and callable(charge),'F4_CORE_BRIDGE_EXACT_REQUEST_AND_ORIGINAL_DUAL_WIRE')
        identifier(cycle);series_id(request)
        require(bounded_window(request),
            'F4_CORE_BRIDGE_FINITE_NATIVE_CADENCE_WINDOW_NOT_HISTORY_EXPANSION')
        cls=IncrementalNonbookJournal if request.kind in {'bars','mark'} else HistoryJournal
        require(type(journal) is cls and not journal.lock.closed and not journal.db.in_transaction
            and journal.root.is_absolute() and journal.root.resolve()==journal.root
            and journal.root!=wire.root.parent and wire.root.parent in journal.root.parents,
            'F4_CORE_BRIDGE_ORIGINAL_PROFILE_AND_OWN_PHASE_JOURNAL')
        self.original,self.request,self.original_wire=journal,request,wire
        self.cycle,self.guard,self.charge=cycle,guard,charge
        self.series=Series('core','okx_core_history_v1',request.kind,request.identity)
        root=journal.root.stat();self.root_node=(root.st_dev,root.st_ino)
        lock=os.fstat(journal.lock.fileno());self.lock_node=(lock.st_dev,lock.st_ino)
        self.binding=None;self.receipt=None;self.params=None
        self.journal=_Journal(self);self.wire=_Wire(self);self.check()

    def check(self):
        self.guard()
        require(not set(('window','ingest','recover','audit','state','next_params','pending_path','_part'))
            &set(vars(self.original)),'F4_CORE_BRIDGE_NO_INSTANCE_GREEN_JOURNAL_METHOD_OVERRIDE')
        require(not self.original.lock.closed,'F4_CORE_BRIDGE_ORIGINAL_WRITER_LOCK_CLOSED')
        root=self.original.root;info=root.stat();lock=root/'writer.lock'
        fd=os.fstat(self.original.lock.fileno());named=lock.stat(follow_symlinks=False)
        require(root.resolve()==root and (info.st_dev,info.st_ino)==self.root_node
            and stat.S_ISREG(fd.st_mode) and fd.st_nlink==1
            and (fd.st_dev,fd.st_ino)==(named.st_dev,named.st_ino)==self.lock_node,
            'F4_CORE_BRIDGE_ORIGINAL_PHYSICAL_ROOT_AND_WRITER_LOCK_FD')
        fcntl.flock(self.original.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        self.original_wire.pauses.assert_open(self.series,now_ms=self.original_wire.clock_ms())

    def proof(self,value):
        """BOTH actual settlements and original first body/observation required."""
        self.check();wire=self.original_wire;receipt=value['receipt'];token=identifier(value['token'])
        require(type(value['raw']) is bytes and receipt.get('http_status')==200
            and type(receipt.get('bytes')) is int and receipt['bytes']==len(value['raw'])
            and hashlib.sha256(value['raw']).hexdigest()==receipt.get('response_sha256')
            and type(receipt.get('observed_at_ms')) is int and 0<receipt['observed_at_ms']<=wire.clock_ms()
            and encoded(decode_envelope(value['raw']))==encoded(value['rows']),
            'F4_CORE_BRIDGE_EXACT_ORIGINAL_BODY_ROWS_AND_RECEIPT')
        link=wire.ledger._link(token)
        original=wire.ledger.db.execute('SELECT state,actual FROM reservations WHERE id=?',(token,)).fetchone()
        require(link['state']=='RESPONSE_DEBITED' and link['response_bytes']==len(value['raw'])
            and original['state']=='SETTLED' and strict_json(original['actual'])==costs(requests=1,response_bytes=len(value['raw'])),
            'F4_CORE_BRIDGE_BOTH_ORIGINAL_ACCOUNTING_SETTLEMENTS')
        return receipt['observed_at_ms']

    def recover_pending(self,binding):
        """Never recover an orphan raw page without its original dual wire."""
        self.check();require(binding==self.binding,'F4_CORE_BRIDGE_EXACT_OWN_BINDING')
        path=self.original.pending_path(binding)
        self.charge('read_bytes',MAX_PAGE_BYTES);raw=bounded(path,MAX_PAGE_BYTES)
        doc=strict_json(raw);state=self.original.state(binding)
        require(type(doc) is dict and set(doc)=={'binding','cursor','observed_at_ms','data'}
            and encoded(doc)==raw and doc['binding']==binding and doc['cursor']==state['cursor'],
            'F4_CORE_BRIDGE_ORIGINAL_RAW_PENDING_BINDING_AND_CANONICAL_BYTES')
        cursor=None if doc['cursor'] is None else int(doc['cursor']);params=self.request.params(cursor)
        value=retained(self.original_wire,PATHS[self.request.kind],params)
        require(value is not None,'F4_CORE_BRIDGE_MISSING_ORIGINAL_RESPONSE_NO_GET_FALLBACK')
        observed=self.proof(value)
        require(encoded(value['rows'])==encoded(doc['data']) and observed==doc['observed_at_ms'],
            'F4_CORE_BRIDGE_PENDING_ROWS_AND_FIRST_ORIGINAL_OBSERVATION')
        return type(self.original).recover(self.original,binding)

    def audit_source(self,*,limits):
        """Full original/raw/current/wire source gate, not the legacy callback.

        Original N04 capture remains unchanged. Its callback/a proposed grid
        watermark cannot substitute for this separately checked source gate.
        Physical public overlap, final settlement/users/CAS still remain.
        """
        from tools.okx_overnight.f_finish_f4_core_acceptance import audit_core
        return audit_core(self,limits=limits,guard=self.guard,charge=self.charge)


class _Wire:
    def __init__(self,bridge):self.bridge=bridge
    @property
    def cycle(self):return self.bridge.cycle
    @property
    def ledger(self):return self.bridge.original_wire.ledger

    def get(self,path,params):
        bridge=self.bridge;bridge.check()
        require(bridge.binding is not None and path==PATHS[bridge.request.kind]
            and params==bridge.original.next_params(bridge.binding),
            'F4_CORE_BRIDGE_ONLY_EXACT_ORIGINAL_JOURNAL_NEXT_REQUEST')
        value=retained(bridge.original_wire,path,params)
        if value is None:value=VenueWire.get(bridge.original_wire,path,params)
        bridge.proof(value);bridge.receipt=value;bridge.params=dict(params)
        return value


class _Journal:
    def __init__(self,bridge):self.bridge=bridge
    def __getattr__(self,name):return getattr(self.bridge.original,name)

    def window(self,request,*,capture_id=None):
        bridge=self.bridge;bridge.check()
        require(request==bridge.request and capture_id==bridge.cycle,
            'F4_CORE_BRIDGE_SAME_FROZEN_REQUEST_AND_CAPTURE_CYCLE')
        binding=type(bridge.original).window(bridge.original,request,capture_id=capture_id)
        require(bridge.binding is None or bridge.binding==binding,'F4_CORE_BRIDGE_NO_WINDOW_REBIND')
        bridge.binding=binding;return binding

    def ingest(self,binding,data,*,observed_ms):
        bridge=self.bridge;bridge.check();value=bridge.receipt
        require(binding==bridge.binding and value is not None
            and bridge.params==bridge.original.next_params(binding)
            and encoded(data)==encoded(value['rows']),'F4_CORE_BRIDGE_INGEST_ONLY_ORIGINAL_NEXT_RESPONSE_ROWS')
        original_observed=bridge.proof(value)
        # The generic original capture's current-time argument is intentionally
        # NOT observation authority: original fsynced wire first receipt wins.
        result=type(bridge.original).ingest(bridge.original,binding,data,observed_ms=original_observed)
        bridge.receipt=None;bridge.params=None;return result

    def recover(self,binding):return self.bridge.recover_pending(binding)

    def audit(self,binding):
        bridge=self.bridge;bridge.check()
        require(binding==bridge.binding,'F4_CORE_BRIDGE_EXACT_OWN_AUDIT_BINDING')
        return type(bridge.original).audit(bridge.original,binding)
