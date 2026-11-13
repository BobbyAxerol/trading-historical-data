"""Exact one-week catalogue / one-day PRIVATE book seed plan; no GET/write.

Reuse the existing H02 decoder and raw_batch planner for native module4 L400
archives. This does not activate N05, replace source qualification or permit
fetching the other six inventory days. N04 PASS remains a prerequisite.
"""
from decimal import Decimal,localcontext
import hashlib

from collectors.okx.catalog import CATALOG_PATH,bucket_ms,decode_catalog,validate_catalog_request
from collectors.okx.client import decode_envelope
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.raw_batch import SCOPES,plan as raw_plan

FIRST='2025-01-01'
LAST='2025-01-07'
MIB=1024**2


def catalogue_requests():
    """Six bounded catalogue requests; exact42slots, no archive download."""
    result=[]
    for (kind,scope),product in sorted(SCOPES.items()):
        params=dict(module='4',instType=kind,dateAggrType='daily',
            begin=bucket_ms(FIRST,'4'),end=bucket_ms(LAST,'4'))
        params['instIdList' if kind=='SPOT' else 'instFamilyList']=scope
        validate_catalog_request(params)
        result.append(dict(product=product,path=CATALOG_PATH,params=params,download_allowed=False))
    return result


def review_catalogue(documents):
    """Consume retained exact response BYTES, reuse locator/calendar checks.

    Source missing/ambiguous/changed locators fail closed; they are not empty
    replay coverage. HTTP/raw SHA, gzip CRC/schema/units/replay bootstrap and
    actual byte/RAM/query acceptance belong to the later approved worker.
    """
    requests=catalogue_requests()
    require(type(documents) is list and len(documents)==6,'N05_SIX_RETAINED_CATALOGUE_RESPONSES')
    expected={hashlib.sha256(encoded({k:item[k] for k in ('path','params')})).hexdigest():item for item in requests}
    seen=set();files=[];proofs={};begin=int(bucket_ms(FIRST,'4'))
    end=int(bucket_ms(LAST,'4'))+86400000
    for document in documents:
        require(type(document) is dict and set(document)=={'path','params','response_bytes'},'N05_PINNED_RESPONSE_SHAPE')
        ident=hashlib.sha256(encoded({k:document[k] for k in ('path','params')})).hexdigest()
        require(ident in expected and ident not in seen,'N05_EXACT_QUERY_SCOPE_NO_DUPLICATE_OR_BTC')
        seen.add(ident);raw=document['response_bytes']
        require(type(raw) is bytes and 0<len(raw)<=4*MIB,'N05_BOUNDED_ORIGINAL_RESPONSE_BYTES')
        decoded=decode_catalog(decode_envelope(raw),document['params'])
        response_sha=hashlib.sha256(raw).hexdigest()
        for item in decoded['files']:
            require(begin<=item['bucket_ms']<end,'N05_NO_SOURCE_DATE_OUTSIDE_APPROVED_INVENTORY')
            require(item['logical_file_key'] not in proofs,'N05_DUPLICATE_CATALOGUE_LOCATOR')
            proofs[item['logical_file_key']]=response_sha
            files.append(item)
    require(seen==set(expected),'N05_ALL_SIX_SCOPE_RESPONSES_REQUIRED')
    # Existing exact pro/legacy public locator grammar, module4, UTC midnight,
    # all six groups x seven days. No synthesized URL or substitute source.
    inventory=raw_plan(files,FIRST,LAST)
    capture=[dict(item,catalogue_response_sha256=proofs[item['logical_file_key']])
        for item in inventory if item['day']==FIRST]
    require(len(inventory)==42 and len(capture)==6
        and {item['product'] for item in capture}==set(SCOPES.values()),'N05_EXACT42_INVENTORY_AND6_SEED_FILES')
    return dict(status='PRIVATE_CATALOGUE_INVENTORY_ONLY_NOT_SOURCE_QUALIFIED',
        inventory_first_day=FIRST,inventory_last_day=LAST,capture_only_day=FIRST,
        inventory=inventory,capture=capture,
        inventory_sha256=hashlib.sha256(encoded(inventory)).hexdigest(),
        source_response_sha256=sorted(set(proofs.values())),
        size_estimates_are_not_download_or_decode_measurements=True,
        capture_requires_n04_pass_and_new_frozen_n05_authority=True,
        actual_source_qualified=False,consumer_released=False,network_requests=0,raw_deleted=0)


def sensitivity(*,actual_raw_bytes,actual_parquet_bytes,usable_bytes):
    """Labelled one-day arithmetic, NOT a guarantee that all2025 will fit.

    Caller must obtain actual six-file/CRC/native-replay acceptance first.
    Does not assume raw pruning, stable volume composition or another grant.
    Existing30day six-group capacity observations must also be reported by
    the caller, rather than replacing them with one potentially quiet day.
    """
    require(all(type(value) is int and value>0 for value in
        (actual_raw_bytes,actual_parquet_bytes,usable_bytes)),'N05_ACTUAL_POSITIVE_BYTES_ONLY')
    with localcontext() as context:
        context.prec=50
        ratio=str(Decimal(actual_parquet_bytes)/Decimal(actual_raw_bytes))
    return dict(status='ONE_DAY_LINEAR_SENSITIVITY_NOT_CAPACITY_GUARANTEE',
        raw_bytes=actual_raw_bytes,parquet_bytes=actual_parquet_bytes,
        parquet_to_compressed_raw_ratio=ratio,
        usable_bytes=usable_bytes,
        projections=[dict(days=days,keep_raw_bytes=days*(actual_raw_bytes+actual_parquet_bytes),
            parquet_only_bytes=days*actual_parquet_bytes,
            exceeds_usable_with_raw=days*(actual_raw_bytes+actual_parquet_bytes)>usable_bytes)
            for days in (1,7,30,365,650)],
        raw_prune_assumed=False,full2025_fit_certified=False,next_batch_authorized=False)
