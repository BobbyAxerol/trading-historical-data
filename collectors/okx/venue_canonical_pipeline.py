"""Connect original minute/current/global audit and a bounded private sink.

The caller owns immutable source admission, real physical auditor/profile and
resource caps. This is NOT a launcher, physical proof from an old worklist,
resumption certificate, public index export or publication authority.
"""
from dataclasses import asdict
import hashlib

from .venue_bars import Instrument, require
from .venue_canonical_batches import MinuteBatches
from .venue_canonical_candidate import Candidate
from .venue_journal import encoded
from .venue_native_rest import MinuteRequest
from .venue_page_acceptance import request_binding
from .venue_readonly_inventory import audit_committed_windows


def stream_candidate(inventory, selected, candidate, *, quarantined_symbols,
                     original, witness, progress=lambda value:None):
    """Audit EVERY committed window; coalesce only nominated clean windows.

    A selected map contains exact binding -> frozen MinuteRequest, at most
    16039 small metadata records, never native rows. Whole-series quarantine
    and ANY pending page in a selected native series block that series. Every
    unchanged source overlap is still compared with current_events. Original
    global cardinality/revision checks are run unchanged, not inferred from
    row counts or an old coverage report. Failed output remains private.
    """
    require(inventory.kind=='minute' and isinstance(candidate,Candidate)
        and isinstance(selected,dict) and 0<len(selected)<=16039
        and isinstance(quarantined_symbols,frozenset)
        and all(isinstance(s,str) and 0<len(s)<=96 for s in quarantined_symbols)
        and all(callable(fn) for fn in (original,witness,progress)),
        'V06_PIPELINE_EXPLICIT_BOUNDED_PRIVATE_CONNECTION')
    states={}
    for state,request in inventory.windows():
        require(state['binding'] not in states,'V06_PIPELINE_DUPLICATE_SOURCE_WINDOW')
        states[state['binding']]=(state,request)
    require(set(selected)<=set(states),'V06_PIPELINE_SELECTED_WINDOW_NOT_INITIALIZED')
    pending_symbols=set()
    for item in inventory.pending():
        require(item['binding'] in states,'V06_PIPELINE_PENDING_UNKNOWN_WINDOW')
        pending_symbols.add(states[item['binding']][1].instrument['inst_id'])
    for binding,request in selected.items():
        require(type(request) is MinuteRequest and request_binding(request)[0]==binding,
            'V06_PIPELINE_EXACT_NOMINATED_REQUEST')
        state,actual=states[binding];instrument=Instrument(**request.instrument).validate()
        require(asdict(request)==asdict(actual) and state['pages']>0
            and state['status']=='REQUEST_BOUNDARY_REACHED'
            and instrument.inst_id not in quarantined_symbols|pending_symbols
            and instrument.listed_ms is not None,
            'V06_PIPELINE_SOURCE_STATE_QUARANTINE_PENDING_LIFECYCLE')
    opened=set();closed=set();sink=None;active=None;pages=0
    digest=hashlib.sha256()

    def audit(page,request):
        nonlocal sink,active,pages
        proof=original(page,request)
        binding=request_binding(request)[0]
        if binding in selected:
            if active is None:
                require(binding not in opened,'V06_PIPELINE_NO_IMPLICIT_REPLAY')
                candidate.begin(request);opened.add(binding);active=binding
                sink=MinuteBatches(request,emit=candidate.add)
            require(active==binding,'V06_PIPELINE_ONE_NATIVE_WINDOW_AT_A_TIME')
            state=states[binding][0]
            sink.add(page,proof,lookup=lambda times:inventory.current_batch(state,request,times))
        physical=dict(binding=binding,ordinal=page['ordinal'],
            physical_files=proof.get('physical_files',[]))
        digest.update(encoded(physical)+b'\n');witness(physical);pages+=1
        if pages%128==0:progress(dict(pages_audited=pages,windows_closed=len(closed),
            current_binding=binding,consumer_released=False))
        return proof

    def report(window):
        nonlocal sink,active
        binding=window['binding']
        if binding in selected:
            require(active==binding and sink is not None,'V06_PIPELINE_MISSING_SELECTED_CHAIN')
            candidate.close(window,sink.finish(window));closed.add(binding)
            active=sink=None

    global_report=audit_committed_windows(inventory,audit=audit,
        consume=lambda state,request,rows:None,report=report,
        reconcile_current=True,reconcile_coverage=True)
    require(active is None and opened==closed==set(selected)
        and global_report['global_current_cardinality_verified'] is True
        and global_report['global_revision_table_empty'] is True,
        'V06_PIPELINE_ALL_NOMINATED_AND_ORIGINAL_GLOBAL_CHECKS_REQUIRED')
    return dict(status='PRIVATE_MINUTE_CANDIDATE_ORIGINAL_AUDIT_NOT_RELEASE',
        original=global_report,candidate=candidate.summary(),
        physical_witness_digest_sha256=digest.hexdigest(),
        pending_series_retained=sorted(pending_symbols),source_history_complete=False,
        data_accepted=False,consumer_released=False,provider_gets=0,raw_deleted=0)
