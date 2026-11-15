"""Join private venue pages to ORIGINAL dual-metered, fsynced wire attempts.

No GET/transport fallback/worker/coverage advance. A native or raw-file hash
alone cannot prove the original request, received timestamp or BOTH ledgers.
Caller still owes accepted scope, native value/current/grid and public/user/
actual-terminal gates. Not an executable updater or a commissioning receipt.
"""
from dataclasses import asdict
import hashlib

from collectors.okx.catalog import strict_json
from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight.f_finish_f4_meter import CommissionLedger
from tools.okx_overnight.f_finish_f4_venue import Window,VenueWire
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.f_finish_f4_revision import retained
from tools.okx_overnight.n04_budget import identifier,costs


def join_venue_receipts(window,records,*,wire,cycle):
    """Only adopt same-cycle retained attempts; never call get/get_or_replay.

    CommissionLedger recovery rechecks exact durable admission/counters and
    fsynced raw/request/received hashes. No fabricated observation, latest
    success choice, response equivalence or new network reservation is used.
    Ledger recovery may finish the SAME pending accounting, never renew it.
    """
    identifier(cycle)
    require(type(window) is Window and type(wire) is VenueWire
        and type(wire.ledger) is CommissionLedger and wire.cycle==cycle
        and type(wire.pauses) is Registry and wire.pauses.db is wire.ledger.db
        and window in wire.venue_windows and type(records) is list and 1<=len(records)<=3,
        'F4_PROVENANCE_EXACT_WINDOW_RETAINED_WIRE_AND_DUAL_LEDGER')
    request=window.request();binding=hashlib.sha256(encoded(asdict(request))).hexdigest()
    lineage=hashlib.sha256();joined=[]
    for ordinal,item in enumerate(records):
        wire.guard(0);require(type(item) is dict and set(item)=={'page','raw'},'F4_PROVENANCE_EXACT_PAGE_RECORD')
        page,raw=item['page'],item['raw']
        require(type(page) is dict and page.get('binding')==binding
            and type(page.get('ordinal')) is int and page['ordinal']==ordinal
            and type(raw) is bytes and 0<len(raw)<=4*1024**2
            and hashlib.sha256(raw).hexdigest()==page.get('raw_sha'),
            'F4_PROVENANCE_ORIGINAL_JOURNAL_PAGE_AND_HASH')
        doc=strict_json(raw)
        require(type(doc) is dict and set(doc)=={'binding','cursor','observed_at_ms','response'}
            and doc['binding']==binding and type(doc['response']) is str
            and type(doc['observed_at_ms']) is int and doc['observed_at_ms']>0,
            'F4_PROVENANCE_EXACT_ORIGINAL_JOURNAL_ENVELOPE')
        params=request.params(doc['cursor'])
        # Invoke the original implementation, never an instance green callback
        # and never a get_or_replay fallback when original evidence is absent.
        value=retained(wire,request.path,params)
        require(value is not None,'F4_PROVENANCE_MISSING_ORIGINAL_ATTEMPT_NO_GET_FALLBACK')
        receipt=value['receipt'];token=identifier(value['token']);response=doc['response'].encode()
        require(value.get('retained_reused') is True and value.get('replay_network_requests')==0
            and value['raw']==response and receipt['observed_at_ms']==doc['observed_at_ms']
            and receipt['http_status']==200 and type(receipt['bytes']) is int
            and receipt['bytes']==len(response)
            and receipt['response_sha256']==hashlib.sha256(response).hexdigest(),
            'F4_PROVENANCE_EXACT_RESPONSE_BYTES_AND_FIRST_ORIGINAL_OBSERVATION')
        link=wire.ledger._link(token)
        record=wire.ledger.db.execute('SELECT state,actual FROM reservations WHERE id=?',(token,)).fetchone()
        require(link['state']=='RESPONSE_DEBITED' and link['response_bytes']==len(response)
            and record['state']=='SETTLED' and strict_json(record['actual'].encode())
                ==costs(requests=1,response_bytes=len(response)),
            'F4_PROVENANCE_BOTH_ORIGINAL_ACCOUNTING_SETTLEMENTS_REQUIRED')
        proof=dict(ordinal=ordinal,token=token,cycle=cycle,finite_token=wire.ledger.token,
            request_sha256=receipt['request_sha256'],response_sha256=receipt['response_sha256'],
            received_ms=receipt['observed_at_ms'],response_bytes=len(response),
            original_shared_state=record['state'],original_finite_link_state=link['state'])
        lineage.update(encoded(proof)+b'\n');joined.append(proof)
    return dict(status='F4_PRIVATE_ORIGINAL_WIRE_JOURNAL_DUAL_LEDGER_JOIN_NOT_RELEASE',
        binding=binding,pages=len(joined),wire_journal_sha256=lineage.hexdigest(),attempts=joined,
        provider_requests_performed_by_join=0,original_first_observations_preserved=True,
        native_value_current_grid_audit_still_required=True,accepted_frontier_advanced=False,
        consumer_released=False,updater_commissioned=False)
