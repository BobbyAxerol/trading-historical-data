"""Strict, bounded metadata-only comparison; never follows latest or writes CAS.

The caller must authenticate the old anchor and clean pre-Work checkpoint.
An equality/diff receipt is evidence only, not worker/publication authority.
"""
import datetime as dt
import hashlib
import json
import math
import re
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight.f_finish_f4_ongoing import ELIGIBLE

MAX_BYTES = 4*1024**2
ROOT_KEYS = frozenset(('artifacts','build','configuration_sha256','created_at','datasets',
    'environment_id','exclusions','git','maintenance_build_evidence','phase_6_5_deribit_raw_trades',
    'phase_8_deribit_quantbt_adapter','phase_e_non_deribit_acceptance','schema_version',
    'source_inventory_reference','status','status_reason','storage','updated_at'))
IDS = ('binance_perpetual_spot_quarterly','binance_metrics_orderbook','vn_stock_daily',
    'vn_derivatives_continuous','vn_daily_matrix','binance_daily_matrix','vn_futures_1m',
    'deribit_btc_options_v1_compact_liquid','deribit_btc_options_v1_snapshot_5m',
    'deribit_btc_options_v1_overlay_5m','deribit_btc_options_v1_execution_proxy_5m',
    'okx_orderbook_v1','okx_eth_coin_derivatives_v1','okx_rfq_public_executions_v1',
    'okx_nitro_market_history_v1','okx_core_history_v1','okx_daily_universe_v1',
    'okx_futures_metrics_5m_v1','okx_ohlcv_1m_v1')
AUDIT_KEYS = frozenset(('audit_sha256','canonical_components','canonical_schema_version',
    'dataset_id','partition_layout_version','source_report_reference','supported_loader_contract_versions'))
SIX_SHA = 'c6330256630f59a97109d656e3d8ba8532b1335af9047c3fde7ea49a86d3c89c'
ALLOWED = frozenset((('updated_at',),('datasets',5,'audit_sha256')))


def sha(raw): return hashlib.sha256(raw).hexdigest()


def _pairs(pairs):
    value = {}
    for key,item in pairs:
        finite.require(key not in value,'F4FULL_MANIFEST_DUPLICATE_JSON_KEY')
        value[key] = item
    return value


def _constant(value):
    raise ValueError('F4FULL_MANIFEST_NONFINITE_JSON_NUMBER')


def strict(raw):
    finite.require(type(raw) is bytes and 0<len(raw)<=MAX_BYTES,'F4FULL_MANIFEST_BYTE_CAP')
    try: value = json.loads(raw,object_pairs_hook=_pairs,parse_constant=_constant)
    except (UnicodeError,RecursionError,json.JSONDecodeError) as error:
        raise ValueError('F4FULL_MANIFEST_INVALID_JSON') from error
    stack=[(value,0)]; nodes=0
    while stack:
        item,depth = stack.pop(); nodes += 1
        finite.require(nodes<=100000 and depth<=32,'F4FULL_MANIFEST_COMPLEXITY_CAP')
        if type(item) is dict:
            finite.require(all(type(k) is str and len(k)<=256 for k in item),
                'F4FULL_MANIFEST_BOUNDED_STRING_KEYS')
            stack.extend((v,depth+1) for v in item.values())
        elif type(item) is list: stack.extend((v,depth+1) for v in item)
        elif type(item) is str:
            finite.require(len(item)<=2*1024**2,'F4FULL_MANIFEST_STRING_CAP')
        else:
            finite.require(type(item) in {int,float,bool,type(None)}
                and (type(item) is not float or math.isfinite(item)),
                'F4FULL_MANIFEST_NATIVE_FINITE_JSON_TYPES')
    finite.require(type(value) is dict and set(value)==ROOT_KEYS and value['status']=='pass'
        and type(value['datasets']) is list and len(value['datasets'])==19
        and all(type(v) is dict for v in value['datasets'])
        and tuple(v.get('dataset_id') for v in value['datasets'])==IDS,
        'F4FULL_MANIFEST_EXACT_ROOT_AND_NINETEEN_ORDERED_DATASETS')
    audit = value['datasets'][5]
    finite.require(set(audit)==AUDIT_KEYS and type(audit['audit_sha256']) is str
        and re.fullmatch('[0-9a-f]{64}',audit['audit_sha256']) is not None,
        'F4FULL_MANIFEST_ONLY_EXACT_BINANCE_DAILY_AUDIT_SCHEMA')
    stamp = value['updated_at']
    finite.require(type(stamp) is str and len(stamp)<=40,'F4FULL_MANIFEST_TYPED_UTC_TIME')
    try: parsed = dt.datetime.fromisoformat(stamp.replace('Z','+00:00'))
    except ValueError as error: raise ValueError('F4FULL_MANIFEST_INVALID_UTC_TIME') from error
    finite.require(parsed.tzinfo is not None and parsed.utcoffset()==dt.timedelta(0),
        'F4FULL_MANIFEST_UTC_UPDATED_AT_REQUIRED')
    return value


def compare(old_raw,new_raw,*,old_pin,new_pin,initial=False):
    """Full type-sensitive diff, not six-entry-only/latest comparison."""
    finite.digest(old_pin); finite.digest(new_pin)
    finite.require(sha(old_raw)==old_pin and sha(new_raw)==new_pin and old_pin!=new_pin,
        'F4FULL_MANIFEST_EXACT_OLD_NEW_BYTES')
    old,new = strict(old_raw),strict(new_raw); changes=[]
    def walk(a,b,path=()):
        finite.require(type(a) is type(b),'F4FULL_MANIFEST_NO_TYPE_DRIFT')
        if type(a) is dict:
            finite.require(set(a)==set(b),'F4FULL_MANIFEST_NO_UNKNOWN_OR_REMOVED_KEYS')
            for key in sorted(a): walk(a[key],b[key],path+(key,))
        elif type(a) is list:
            finite.require(len(a)==len(b),'F4FULL_MANIFEST_NO_LIST_LENGTH_DRIFT')
            for i,(x,y) in enumerate(zip(a,b)): walk(x,y,path+(i,))
        elif a!=b: changes.append(path)
    walk(old,new)
    finite.require(changes and set(changes)<=ALLOWED,
        'F4FULL_MANIFEST_ONLY_BINANCE_AUDIT_UPDATED_AT')
    old_six={v['dataset_id']:v for v in old['datasets'] if v['dataset_id'] in ELIGIBLE}
    new_six={v['dataset_id']:v for v in new['datasets'] if v['dataset_id'] in ELIGIBLE}
    finite.require(len(old_six)==6 and old_six==new_six,
        'F4FULL_MANIFEST_ALL_SIX_ENTRIES_IDENTICAL')
    six = sha(finite.encoded(new_six))
    if initial:
        from tools.okx_overnight import f4full_authority as authority
        finite.require((old_pin,new_pin)==(authority.OLD_MANIFEST,authority.MANIFEST)
            and set(changes)==ALLOWED and six==SIX_SHA,
            'F4FULL_MANIFEST_EXACT_APPROVED_INITIAL_BRIDGE')
    finite.require(dt.datetime.fromisoformat(new['updated_at'].replace('Z','+00:00'))
        >=dt.datetime.fromisoformat(old['updated_at'].replace('Z','+00:00')),
        'F4FULL_MANIFEST_METADATA_CLOCK_CANNOT_ROLL_BACK')
    return dict(schema='HMD_F4FULL_EXACT_METADATA_DIFF_V1',old_sha256=old_pin,
        new_sha256=new_pin,changed_paths=[list(p) for p in changes],
        six_entries_sha256=six,initial_approved_transition=initial,
        full_json_compared=True,canonical_manifest_written=False)


def checkpoint_receipt(diff,*,source_sha256,binding,verified_ms,pending_work,
                       work_started,previous_receipt_sha256):
    """Pure receipt shape; caller must independently attest all checkpoint facts."""
    finite.require(type(diff) is dict and set(diff)=={'schema','old_sha256','new_sha256',
        'changed_paths','six_entries_sha256','initial_approved_transition','full_json_compared',
        'canonical_manifest_written'} and diff.get('schema')=='HMD_F4FULL_EXACT_METADATA_DIFF_V1'
        and diff.get('full_json_compared') is True
        and diff.get('canonical_manifest_written') is False
        and type(diff.get('initial_approved_transition')) is bool
        and type(diff.get('changed_paths')) is list and 0<len(diff['changed_paths'])<=2
        and all(type(p) is list and tuple(p) in ALLOWED for p in diff['changed_paths'])
        and len({tuple(p) for p in diff['changed_paths']})==len(diff['changed_paths']),
        'F4FULL_MANIFEST_FULL_DIFF_REQUIRED')
    for key in ('old_sha256','new_sha256','six_entries_sha256'): finite.digest(diff[key])
    finite.require(type(pending_work) is int and pending_work==0 and work_started is False
        and type(verified_ms) is int and verified_ms>0,'F4FULL_MANIFEST_CLEAN_PRE_WORK_ONLY')
    for pin in (source_sha256,binding,previous_receipt_sha256): finite.digest(pin)
    return dict(schema='HMD_F4FULL_PRE_WORK_METADATA_RECEIPT_V1',diff=diff,
        source_sha256=source_sha256,binding=binding,verified_ms=verified_ms,
        previous_receipt_sha256=previous_receipt_sha256,
        pending_work=0,work_started=False,worker_retry_authorized=False)
