"""Persist ORIGINAL retained-wire revisions before a new cycle can retry.

No GET fallback, unpause, repair or acceptance. Only the original replay
implementation's EXACT two-success/changed-bytes failure is classified here.
Unknown/missing/tampered evidence remains its original failure, never zero
cost or a fabricated exchange revision. Full native/public audit still owed.
"""
import hashlib

from collectors.okx.catalog import QualificationError,strict_json
from collectors.okx.client import decode_envelope
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_wire import ReplayWire
from tools.okx_overnight.n04_wire import MAX_RESPONSE,digest,exclusive

CHANGED='F4_MULTIPLE_SUCCESSFUL_RESPONSES_DIFFER_SOURCE_REVISION'


def retained(wire,path,params):
    """Original replay only; retain first immutable stop on a proven revision.

    Called by exact VenueWire and the independent private provenance join.
    Neither an overridden retained callback nor get/get_or_replay can stand
    in for the original verification. A stop is not source qualification.
    """
    from tools.okx_overnight.f_finish_f4_venue import VenueWire
    from tools.okx_overnight.f_finish_f4_worker import bounded
    require(type(wire) is VenueWire and type(wire.pauses) is Registry
        and wire.pauses.db is wire.ledger.db,'F4_REVISION_EXACT_WIRE_AND_ORIGINAL_SHARED_STOP_REGISTRY')
    try:return ReplayWire.retained(wire,path,params)
    except QualificationError as failure:
        if str(failure)!=CHANGED:raise
        series=wire._validate(path,params);wire.guard(0)
        records=wire.ledger.db.execute("SELECT id,state FROM reservations WHERE kind='get' "
            "AND cycle=? AND item=? ORDER BY started_ms,id LIMIT 3",(wire.cycle,digest([path,params]))).fetchall()
        require(len(records)==2 and all(row['state']=='SETTLED' for row in records),
            'F4_REVISION_EXACT_TWO_ORIGINAL_SETTLED_ATTEMPTS')
        attempts=[];hashes=[]
        for record in records:
            wire.guard(0);folder=wire.root/record['id']
            request=strict_json(bounded(folder/'request.json',65536))
            receipt=strict_json(bounded(folder/'received.json',16384))
            response=bounded(folder/'response.bin',MAX_RESPONSE)
            response_sha=hashlib.sha256(response).hexdigest()
            require(request.get('token')==record['id'] and request.get('cycle')==wire.cycle
                and request.get('path')==path and request.get('params')==params
                and receipt.get('request_sha256')==digest(request) and receipt.get('response_sha256')==response_sha
                and receipt.get('http_status')==200 and type(receipt.get('bytes')) is int
                and receipt['bytes']==len(response) and type(receipt.get('observed_at_ms')) is int
                and receipt['observed_at_ms']>0,'F4_REVISION_ORIGINAL_PHYSICAL_WIRE_RECHECK')
            decode_envelope(response)  # two successful original envelopes only
            hashes.append(response_sha)
            attempts.append(dict(token=record['id'],receipt=receipt))
        require(len(set(hashes))==2,'F4_REVISION_NO_CHANGED_SUCCESSFUL_BODY_AFTER_RECHECK')
        body=encoded(dict(schema='HMD_F4_ORIGINAL_WIRE_REVISION_STOP_V1',series_key=series.key(),
            cycle=wire.cycle,request_item_sha256=digest([path,params]),attempts=attempts,
            native_public_acceptance_required=True))
        require(len(body)<=65536,'F4_REVISION_BOUNDED_PRIVATE_STOP_EVIDENCE')
        stop=wire.root/('f4-wire-revision-'+digest([wire.cycle,path,params])+'.json')
        if stop.exists():require(bounded(stop)==body,'F4_REVISION_ORIGINAL_STOP_EVIDENCE_CANNOT_CHANGE')
        else:exclusive(stop,body)
        wire.pauses.pause(series,cycle=wire.cycle,evidence_sha256=hashlib.sha256(body).hexdigest(),
            reason='NATIVE_SOURCE_REVISION',observed_ms=max(row['receipt']['observed_at_ms'] for row in attempts),
            now_ms=wire.clock_ms())
        raise
