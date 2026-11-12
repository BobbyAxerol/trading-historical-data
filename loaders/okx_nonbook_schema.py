"""Reader schema mirror, parity-tested; no collector/private-code dependency.

Keep legacy frozen capture source self-contained: do not add imports to a packet
whose ZIP enumerates only collectors. Tests enforce identical schema factory and
numeric fields/semantics on each side of the wheel boundary.
"""
from decimal import Decimal
import hashlib
import json

TEXT = ('venue', 'entity', 'instrument', 'currency', 'series_kind', 'rate_role',
        'native_rate_basis', 'product_scope', 'source_rate_field', 'source_endpoint',
        'source_sha256', 'known_time_basis', 'annualization_convention_id', 'raw_json',
        'event_key', 'bar', 'price_role', 'native_quantity_unit', 'trade_id', 'aggressor_side', 'mechanism')
NUMERIC = ('native_rate', 'predicted_rate_retrospective', 'lending_rate', 'open', 'high',
           'low', 'close', 'volume', 'volume_ccy', 'volume_quote', 'price', 'quantity')


def schema():
    import pyarrow as pa
    return pa.schema([(k, pa.string()) for k in TEXT] +
        [(k, pa.int64()) for k in ('event_ts_ms', 'observed_at_ms', 'known_from_ms')] +
        [('capacity_observed', pa.bool_())] + [(k, pa.decimal128(38, 24 if 'rate' in k else 18)) for k in NUMERIC],
        metadata={b'contract': b'hmd-okx-core-history-v1', b'exact_numeric': b'decimal128_rates24_prices18',
                  b'knowledge_policy': b'EXPLICIT_HISTORICAL_EVENT_TIME_ASSUMPTION', b'private_data': b'false'})


def market_digest(row):
    """Native typed-value identity, excluding acquisition-only provenance."""
    def scalar(value):
        if isinstance(value, Decimal):
            text = format(value, 'f')
            return text.rstrip('0').rstrip('.') if '.' in text else text
        return value
    value = {k: scalar(v) for k, v in row.items() if k not in {'observed_at_ms', 'source_sha256', 'raw_json'}}
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()
