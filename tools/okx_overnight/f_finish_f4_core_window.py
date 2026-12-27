"""Native-cadence time bounds; not admission, pagination or coverage proof.

Minute grids/trades retain 300 minutes. Sparse funding/borrow reuse N04's
original 14-day REST bound: a five-hour cap could never reach an eight-hour
funding event. Page/row/byte/GET limits and exact public overlap remain separate
mandatory gates. Silence never certifies continuity or advances a frontier.
"""
from collectors.okx.core_history import HistoryRequest
from collectors.okx.venue_bars import DAY,MINUTE,require


def span_limit(kind):
    require(kind in {'bars','mark','index','trades','funding','borrow'},
        'F4_CORE_KNOWN_NATIVE_CADENCE')
    return 14*DAY if kind in {'funding','borrow'} else 300*MINUTE


def bounded_window(request):
    return (type(request) is HistoryRequest and request.kind in
        {'bars','mark','index','trades','funding','borrow'}
        and type(request.start_ms) is type(request.end_ms) is int
        and 0<request.start_ms<request.end_ms<=request.start_ms+span_limit(request.kind))
