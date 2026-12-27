"""Pure terms for the owner's 25--26 November UTC day-cap exception.

NOT installed authority, a ledger adapter, or permission to start a worker.
The existing frozen worker does not import this module. Integration requires
an authenticated additive witness and qualification of the changed source;
never patch a running worker, the old ZIP, old authority, or reservation rows.
"""
from copy import deepcopy

GIB = 1024**3
DAY = 86400000
START_MS = 1795564800000  # 25 November 2026 00:00 UTC.
END_MS = 1795737600000    # 27 November 2026 00:00 UTC, exclusive.
ORDINARY = dict(requests=3000, response_bytes=GIB, cpu_millis=8000000,
                wall_millis=14400000, read_bytes=64*GIB, output_bytes=4*GIB)
EXCEPTION = dict(requests=4000, response_bytes=2*GIB, cpu_millis=16000000,
                 wall_millis=43200000, read_bytes=256*GIB, output_bytes=12*GIB)
WORKER = 'a2aa2d7b4c4120f22bd3dee78caa6ded4c04fb38594cb600279450b4341d2119'
ORIGINAL_ZIP = '760d7bcb5cc9e9fe916b3a5bf03771be14209bbf2a49449a4052d29415c07825'
MANIFEST = 'f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52'


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def approved_terms():
    """Exact numerical exception; not a self-authenticating approval receipt."""
    return dict(schema='HMD_F4_DATED_DAY_TERMS_20261126_V1',
                utc_start_ms=START_MS, utc_end_ms=END_MS,
                ordinary_caps=dict(ORDINARY), dated_caps=dict(EXCEPTION),
                finite_worker_token=WORKER, financial_source_zip_sha256=ORIGINAL_ZIP,
                manifest_sha256=MANIFEST, first_epoch=1795331851,
                hard_end_epoch=1795935908, reset_old_costs=False,
                reset_packet_caps=False, change_worker_cpu_ram=False,
                change_rate_limit=False)


def _exact(value, expected):
    """Reject bool-as-int, missing/extra fields and nested type coercion."""
    if type(value) is not type(expected):
        return False
    if type(expected) is dict:
        return value.keys() == expected.keys() and all(
            _exact(value[key], expected[key]) for key in expected)
    return value == expected


def select_caps(*, base, now_ms, terms, finite_worker_token,
                financial_source_zip_sha256, manifest_sha256,
                commissioning_complete=False):
    """Pure selector AFTER an integrator authenticates the immutable witness.

    An absent witness means ordinary limits. Malformed supplied terms refuse,
    including outside the date window; do not hide corruption as expiry.
    No counters, reservations, first clock or per-transaction limits change.
    """
    require(_exact(base, ORDINARY), 'F4_DATED_UNCHANGED_ORDINARY_POLICY')
    require(type(now_ms) is int and now_ms >= 0, 'F4_DATED_EXACT_UTC_CLOCK')
    require(type(commissioning_complete) is bool, 'F4_DATED_EXACT_DONE_FLAG')
    if terms is None:
        return dict(base)
    require(_exact(terms, approved_terms()), 'F4_DATED_EXACT_APPROVED_TERMS')
    require((finite_worker_token, financial_source_zip_sha256, manifest_sha256)
            == (WORKER, ORIGINAL_ZIP, MANIFEST), 'F4_DATED_ORIGINAL_FINANCIAL_BINDINGS')
    if commissioning_complete or not START_MS <= now_ms < END_MS:
        return dict(base)
    return deepcopy(terms['dated_caps'])
