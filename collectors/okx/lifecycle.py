"""Observed OKX delivery/exercise facts, not a reconstructed payoff model."""
import datetime as dt
import re

from .catalog import QualificationError, epoch_ms, exact_decimal


def normalize_expiries(document, *, source_sha256):
    kind = document['params']['instType']
    if (kind not in {'FUTURES', 'OPTION'} or document['params']['instFamily'] != 'ETH-USD'
            or document['path'] != '/api/v5/public/delivery-exercise-history'):
        raise QualificationError('explicit ETH coin lifecycle source required')
    seen = set()
    for group in document['rows']:
        stamp = epoch_ms(group['ts'])
        for detail in group['details']:
            name, outcome = detail['insId'], detail['type']  # OKX uses insId here, not instId.
            pattern = r'ETH-USD-([0-9]{6})' + (r'-([0-9]+(?:\.[0-9]+)?)-([CP])' if kind == 'OPTION' else '')
            match = re.fullmatch(pattern, name)
            allowed = {'exercised', 'expired_otm'} if kind == 'OPTION' else {'delivery'}
            if not match or outcome not in allowed or (name, stamp) in seen:
                raise QualificationError('lifecycle identity/outcome/duplicate conflict')
            expiry_day = dt.datetime.strptime(match[1], '%y%m%d').date()
            if dt.datetime.fromtimestamp(stamp/1000, dt.timezone.utc).date() != expiry_day:
                raise QualificationError('lifecycle date conflicts with native dated identity')
            seen.add((name, stamp))
            yield dict(venue='OKX', instrument=name, inst_type=kind, event_kind='expiry',
                event_ts_ms=stamp, observed_at_ms=document['observed_at_ms'], known_from_ms=stamp,
                known_time_basis='HISTORICAL_EVENT_TIME_ASSUMPTION_NOT_OBSERVED_PUBLICATION',
                fixing_index_price=str(exact_decimal(detail['px'], positive=True)), fixing_price_ccy='USD',
                settlement_ccy='ETH', outcome=outcome, source_sha256=source_sha256,
                source_endpoint=document['path'], economic_conversion=False,
                payoff_amount=None, contract_factors_known=False)
