"""Source-only equivalent archive checker, never a running-worker replacement.

Reuse the ORIGINAL normalize_record code in a PRIVATE function namespace;
never modify module globals, existing exact_checker, receipts or proof pins.
All source records are still normalized and compared field-for-field. The
reference checker remains the differential oracle before any real activation.
"""
from collections import OrderedDict
from decimal import Decimal,InvalidOperation,localcontext
import json
from types import FunctionType,SimpleNamespace

from collectors.okx import nonbook_archive as archive
from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import (TEXT,NUMERIC,AMOUNT_FIELDS,
    LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE)
from collectors.okx.nonbook_input import API_STATUS
from collectors.okx.nonbook_t1 import require
from tools.okx_overnight.a1_exact import exact_checker

FIELDS=TEXT+('event_ts_ms','observed_at_ms','known_from_ms','capacity_observed')


class PreparedNumericRow:
    """Same exact precision policy; precompute immutable Decimal constants.

    One local100-digit context per row rather than per present numeric field.
    No float, rounding/quantized-value substitution or mutable history cache.
    """
    def __init__(self):
        self.spec={}
        for profile in (LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE):
            specs=[]
            for key in NUMERIC:
                scale=24 if 'rate' in key or (profile==NONBOOK_NUMERIC_PROFILE and key in AMOUNT_FIELDS) else 18
                specs.append((key,Decimal((0,(1,),38-scale)),Decimal((0,(1,),-scale))))
            self.spec[profile]=tuple(specs)

    def __call__(self,row,*,numeric_profile=LEGACY_NUMERIC_PROFILE):
        if numeric_profile not in (LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE):
            raise QualificationError('unsupported exact numeric profile')
        result={key:row.get(key) for key in FIELDS}
        try:
            with localcontext() as ctx:
                ctx.prec=100
                for key,limit,quantum in self.spec[numeric_profile]:
                    value=row.get(key)
                    if value is None:result[key]=None;continue
                    if isinstance(value,(float,bool)):raise InvalidOperation
                    exact=Decimal(value)
                    if not exact.is_finite() or abs(exact)>=limit or exact!=exact.quantize(quantum):
                        raise InvalidOperation
                    result[key]=exact
        except (InvalidOperation,ValueError,TypeError):
            raise QualificationError('numeric value needs a new exact precision profile') from None
        return result


class BoundedDates:
    """At most16 previously VALID native %y%m%d parses, not instrument history."""
    def __init__(self):self.values=OrderedDict()

    def __call__(self,text,fmt):
        if fmt!='%y%m%d' or type(text) is not str or len(text)!=6:
            return archive.dt.datetime.strptime(text,fmt)
        if text in self.values:
            self.values.move_to_end(text);return self.values[text]
        parsed=archive.dt.datetime.strptime(text,fmt)  # invalid dates NEVER cache
        self.values[text]=parsed
        if len(self.values)>16:self.values.popitem(last=False)
        return parsed


def private_normalizer(numeric,dates):
    """Same compiled normalizer logic, explicit private dependency injection.

    This is NOT monkeypatching the imported module/function. New date helper
    handles only the one original operation used by normalize_record. Future
    unrecognized datetime operations fail closed instead of being ignored.
    """
    original=archive.normalize_record
    require(original.__closure__ is None,'PREPARED_EXACT_NO_HIDDEN_NORMALIZER_CLOSURE')
    globals_copy=dict(original.__globals__)
    globals_copy.update(numeric_row=numeric,dt=SimpleNamespace(datetime=SimpleNamespace(strptime=dates)))
    fn=FunctionType(original.__code__,globals_copy,'prepared_normalize_record',original.__defaults__)
    fn.__kwdefaults__=dict(original.__kwdefaults__ or {})
    return fn


class PreparedArchiveChecker:
    """All original archive-row checks; immutable source SHA checked once.

    EVERY row still equals the fixed valid SHA. This implies its original
    string/length/hex predicates, without scanning those same64characters
    again. Unknown/API reports continue through the ORIGINAL checker.
    """
    def __init__(self,report,reference):
        self.reference=reference
        self.source=dict(report['source']);self.observed_ms=report['observed_at_ms']
        self.raw_sha=report['raw_sha256'];self.numeric_profile=report.get('numeric_profile',LEGACY_NUMERIC_PROFILE)
        require(type(self.raw_sha) is str and len(self.raw_sha)==64
            and all(c in '0123456789abcdef' for c in self.raw_sha),'A1_ARCHIVE_SOURCE_PIN')
        self.profile=archive.CsvProfile(**dict(report['profile'],
            header=tuple(report['profile']['header']),columns=tuple(report['profile']['columns'])))
        self.numeric=PreparedNumericRow();self.dates=BoundedDates()
        self.normalizer=private_normalizer(self.numeric,self.dates)

    def __call__(self,row):
        # Arrow string columns produce exact str, never custom comparison/
        # iteration objects. Retain original behavior for unexpected Python
        # subclasses/types rather than trusting overloaded equality as proof.
        if type(row['source_sha256']) is not str:return self.reference(row)
        require(row['venue']=='OKX' and row['capacity_observed'] is False
            and row['series_kind'] in {'bars','mark','index','trades'}
            and row['source_sha256']==self.raw_sha
            and len((row['raw_json'] or '').encode())<=65536,'A1_ROW_PROVENANCE')
        raw=json.loads(row['raw_json']);lineage=raw['__hmd_archive_lineage']
        require(lineage['logical_file_key']==self.source['logical_file_key'],'A1_ARCHIVE_LINEAGE')
        expected=self.normalizer([raw[key] for key in self.profile.header],self.profile,self.source,
            observed_ms=self.observed_ms,raw_sha256=self.raw_sha,
            member_name=lineage['member'],member_row_ordinal=lineage['member_row_ordinal'],
            source_row_ordinal=lineage['source_row_ordinal'],numeric_profile=self.numeric_profile)
        require(row==expected and row['known_from_ms']>=row['event_ts_ms'],'A1_EXACT_SOURCE_ROW')


def prepared_checker(report):
    # Existing layout/receipt/CRC/profile checks remain the authority. This
    # validates the same captured inputs but does not call/waive any row check.
    reference=exact_checker(report)
    if report['status']==API_STATUS or type(report['raw_sha256']) is not str:return reference
    return PreparedArchiveChecker(report,reference)
