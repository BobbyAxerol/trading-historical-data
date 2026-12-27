"""Equivalent market SHA256 with bounded, per-artifact constant JSON segments.

Source-only until separately measured/wired into a new qualified A1 context.
Never replaces exact_checker, hashes fewer fields, authenticates a prefix or
changes provenance policy. No worker imports this module at preparation.
"""
from decimal import Decimal
import hashlib
import json
from json.encoder import encode_basestring_ascii

from collectors.okx.history_ingest import PROVENANCE
from collectors.okx.history_storage import NUMERIC
from collectors.okx.nonbook_archive import market_digest

CHANGING = frozenset(('instrument','event_ts_ms','known_from_ms','event_key',
                     'trade_id','aggressor_side','mechanism'))


def token(value):
    """Exactly the existing scalar→canonical JSON bytes, including signed zero."""
    if isinstance(value, Decimal):
        text = format(value, 'f')
        value = text.rstrip('0').rstrip('.') if '.' in text else text
    if value is None: return b'null'
    if type(value) is str: return encode_basestring_ascii(value).encode('ascii')
    if type(value) is bool: return b'true' if value else b'false'
    if type(value) is int: return str(value).encode('ascii')
    # Non-schema values retain the original JSON encoder's exact behavior/
    # exceptions; never turn NaN/unsupported objects into a successful digest.
    return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


class PreparedMarketDigest:
    """One bounded template, not a growing cache of instruments or events.

    Every call covers ALL non-provenance keys/values. Static-field/key drift
    uses the original implementation, not a partial digest or missing field.
    Caller MUST still perform full exact source-row checks before hashing.
    """
    def __init__(self, example):
        self.keys = frozenset(example)-PROVENANCE
        self.fixed = self.dynamic = self.segments = None
        if (not 1 <= len(self.keys) <= 128
                or any(type(k) is not str or len(k)>128 for k in self.keys)):
            return
        changing = (CHANGING | {key for key in NUMERIC if example.get(key) is not None}
                    | {key for key in self.keys if isinstance(example[key],Decimal)})
        # Only immutable schema scalars become stored constants. Unknown
        # containers use the reference path, without retaining mutable input.
        fixed = {key:example[key] for key in self.keys-changing}
        if any(type(value) not in (str,int,bool,type(None),Decimal) for value in fixed.values()):
            return
        segments=[];dynamic=[];constant=b'{'
        for index,key in enumerate(sorted(self.keys)):
            constant += (b',' if index else b'')+token(key)+b':'
            if key in changing:
                segments.append(constant);constant=b'';dynamic.append(key)
            else:
                constant += token(example[key])
        segments.append(constant+b'}')
        if sum(map(len,segments))>65536: return
        self.fixed,self.dynamic,self.segments=fixed,tuple(dynamic),tuple(segments)
        # Independent reference equality on the initialization row. This is a
        # local invariant, NOT source qualification or an actual-data benchmark.
        if self(example)!=market_digest(example):
            raise ValueError('A1_PREPARED_DIGEST_REFERENCE_BYTES_MISMATCH')

    def __call__(self,row):
        if (self.fixed is None or frozenset(row)-PROVENANCE!=self.keys
                or any(key not in row or type(row[key]) is not type(value)
                    or row[key]!=value for key,value in self.fixed.items())):
            return market_digest(row)
        pieces=[]
        for prefix,key in zip(self.segments,self.dynamic):
            pieces.extend((prefix,token(row[key])))
        pieces.append(self.segments[-1])
        return hashlib.sha256(b''.join(pieces)).hexdigest()
