"""H07 dated identity and causal selection. Observed data never becomes proxy."""
from __future__ import annotations

from decimal import Decimal, InvalidOperation, localcontext

from .okx_history import OkxHistoryUnavailable, resolve
from .okx_replay import _pinned_json, _root, _utc_ms


def exact(value):
    if isinstance(value, (float, bool)) or not isinstance(value, (str, int, Decimal)):
        raise OkxHistoryUnavailable('exact source decimal required')
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise OkxHistoryUnavailable('invalid decimal') from exc
    if not result.is_finite() or result <= 0 or len(result.as_tuple().digits) > 76:
        raise OkxHistoryUnavailable('invalid/unbounded positive decimal')
    return result


def rules_asof(revisions, *, instruments, at_ms):
    result = []
    for name in instruments:
        eligible = [r for r in revisions if r['instrument'] == name
                    and r['valid_from_ms'] <= at_ms and r['known_from_ms'] <= at_ms
                    and (r.get('valid_to_ms') is None or at_ms < r['valid_to_ms'])
                    and (r.get('known_to_ms') is None or at_ms < r['known_to_ms'])]
        if not eligible:
            raise OkxHistoryUnavailable('INSTRUMENT_NOT_FOUND_ASOF: current rules are never backdated')
        latest = max(eligible, key=lambda r: (r['known_from_ms'], r['valid_from_ms']))
        same = [r for r in eligible if (r['known_from_ms'], r['valid_from_ms']) == (latest['known_from_ms'], latest['valid_from_ms'])]
        if len({r['revision_sha256'] for r in same}) != 1:
            raise OkxHistoryUnavailable('conflicting dated instrument revisions')
        result.append(dict(latest))
    return result


def select_option_candidates(revisions, reference, *, at_ms, max_reference_age_ms,
                             held=(), held_coverage=()):
    """Inclusive +/-20%, all eligible expiries and both rights, past index only.

    Held IDs are not filtered out on corridor exit; absence of their execution
    coverage rejects the affected run, never fabricates liquidity/forced close.
    """
    if (type(max_reference_age_ms) is not int or max_reference_age_ms <= 0
            or reference.get('instrument') != 'ETH-USD' or reference.get('role') != 'INDEX'
            or reference.get('venue') != 'OKX' or reference['event_ms'] > reference['known_ms']
            or reference['known_ms'] > at_ms or at_ms-reference['event_ms'] > max_reference_age_ms):
        raise OkxHistoryUnavailable('MISSING_STALE_FUTURE_OR_WRONG_INDEX')
    spot = exact(reference['price'])
    selected, eligible_ids = [], set()
    for revision in revisions:
        if (revision.get('inst_type') != 'OPTION' or revision.get('family') != 'ETH-USD'
                or revision.get('settlement_ccy') != 'ETH' or revision.get('option_right') not in {'C', 'P'}):
            continue
        if revision['known_from_ms'] > at_ms or revision['valid_from_ms'] > at_ms or revision['expiry_ms'] <= at_ms:
            continue
        if (revision.get('valid_to_ms') is not None and at_ms >= revision['valid_to_ms']) or (
                revision.get('known_to_ms') is not None and at_ms >= revision['known_to_ms']):
            continue
        eligible_ids.add(revision['instrument'])
        strike = exact(revision['strike'])
        with localcontext() as ctx:
            ctx.prec = 90
            inside = Decimal('0.8')*spot <= strike <= Decimal('1.2')*spot
        if inside or revision['instrument'] in held:
            if revision['instrument'] in held and revision['instrument'] not in held_coverage:
                raise OkxHistoryUnavailable('HELD_COVERAGE_NOT_ACCEPTED_NO_FORCED_CLOSE')
            selected.append(dict(revision, entry_eligible=inside,
                                 held_pin=revision['instrument'] in held,
                                 reference_event_ms=reference['event_ms'], reference_known_ms=reference['known_ms']))
    if set(held)-eligible_ids:
        raise OkxHistoryUnavailable('held contract absent/expired; explicit lifecycle evidence required')
    names = [r['instrument'] for r in selected]
    if len(set(names)) != len(names):
        raise OkxHistoryUnavailable('pin one effective revision per option before selection')
    return sorted(selected, key=lambda r: (r['expiry_ms'], exact(r['strike']), r['option_right']))


class HistoricalInstrumentRules:
    def __init__(self, *, storage_root=None):
        self.storage_root = _root(storage_root)

    def load_asof(self, *, venue, instruments, as_of, snapshot_id=None, check_val=True):
        if venue != 'OKX' or check_val is not True or not isinstance(instruments, (list, tuple)) or not 1 <= len(instruments) <= 1024:
            raise OkxHistoryUnavailable('explicit bounded OKX instrument rule request required')
        bundle, _ = resolve(self.storage_root, snapshot_id)
        return rules_asof(bundle.get('instrument_revisions', []), instruments=instruments, at_ms=_utc_ms(as_of))


class HistoricalOptionChain:
    def __init__(self, *, storage_root=None):
        self.storage_root = _root(storage_root)

    def select_asof(self, **request):
        """Native-ID ATM metadata + explicit held preflight, no book payload.

        This additive opt-in view is NOT the stricter dated-factor/observed-
        quote chain. Use selected concrete IDs with existing quote/replay
        routes; held-day inventory never certifies future quote freshness.
        """
        from .okx_selection import select_native_asof
        return select_native_asof(self.storage_root, **request)

    def load_asof(self, *, venue, underlying, settlement_scope, as_of, quote_source,
                  max_quote_age_ms, snapshot_id=None, check_val=True, **filters):
        if (venue != 'OKX' or underlying != 'ETH' or settlement_scope != 'coin'
                or quote_source != 'observed' or check_val is not True
                or set(filters)-{'dte_min', 'dte_max', 'option_type','instruments','selection_policy'}
                or type(max_quote_age_ms) is not int or max_quote_age_ms <= 0):
            raise OkxHistoryUnavailable('explicit observed ETH coin scope required; no proxy/other venue fallback')
        if filters.get('option_type') not in {None, 'C', 'P', 'call', 'put'}:
            raise OkxHistoryUnavailable('invalid option right filter')
        dte_bounds = {}
        for name in ('dte_min', 'dte_max'):
            value = filters.get(name)
            if value is not None:
                try:
                    bound = Decimal(str(value))
                except InvalidOperation as exc:
                    raise OkxHistoryUnavailable('invalid DTE bound') from exc
                if isinstance(value, bool) or not bound.is_finite() or bound < 0:
                    raise OkxHistoryUnavailable('invalid DTE bound')
                dte_bounds[name] = bound
        if ('dte_min' in dte_bounds and 'dte_max' in dte_bounds
                and dte_bounds['dte_min'] > dte_bounds['dte_max']):
            raise OkxHistoryUnavailable('reversed DTE bounds')
        at = _utc_ms(as_of)
        if 'instruments' in filters or 'selection_policy' in filters:
            if (filters.get('selection_policy')!='explicit_instruments'
                    or set(filters)-{'instruments','selection_policy'}):
                raise OkxHistoryUnavailable('explicit identity view cannot silently apply ATM/DTE filters')
            from .okx_derivative_books import explicit_quotes_asof
            rows=explicit_quotes_asof(self.storage_root,instruments=filters.get('instruments'),
                at_ms=at,max_quote_age_ms=max_quote_age_ms,snapshot_id=snapshot_id)
            import pandas as pd
            return pd.DataFrame(rows)
        bundle, _ = resolve(self.storage_root, snapshot_id)
        # Quotes require independent observed release authority, not just a current
        # instrument registry or raw archive. Do not accept caller-supplied quotes.
        if 'option_chain_reference' not in bundle:
            raise OkxHistoryUnavailable('OBSERVED_OPTION_QUOTES_UNAVAILABLE_IN_ACCEPTED_SCOPE')
        _, surface = _pinned_json(self.storage_root, bundle['option_chain_reference'])
        if surface.get('status') != 'PASS_OBSERVED_NATIVE_OPTIONS' or surface.get('quote_source') != 'observed':
            raise OkxHistoryUnavailable('OPTION_QUOTE_PROFILE_NOT_QUALIFIED')
        candidates = [q for q in surface.get('quotes', [])
                      if q['event_ms'] <= q['known_ms'] <= at and at-q['event_ms'] <= max_quote_age_ms]
        if not candidates:
            raise OkxHistoryUnavailable('OBSERVED_OPTION_QUOTES_UNAVAILABLE_IN_ACCEPTED_SCOPE')
        refs = [r for r in surface['index_references'] if r['event_ms'] <= r['known_ms'] <= at]
        if not refs:
            raise OkxHistoryUnavailable('MISSING_CAUSAL_INDEX')
        reference = max(refs, key=lambda r: (r['known_ms'], r['event_ms']))
        revisions = surface['instrument_revisions']
        revisions = rules_asof(revisions, instruments=sorted({q['instrument'] for q in candidates}), at_ms=at)
        selected = select_option_candidates(revisions, reference, at_ms=at,
            max_reference_age_ms=surface['index_max_age_ms'])
        output = []
        for revision in selected:
            name = revision['instrument']
            quotes = [q for q in candidates if q['instrument'] == name]
            latest = max(quotes, key=lambda q: (q['known_ms'], q['event_ms'], q['source_order']))
            if (latest.get('settlement_ccy') != 'ETH' or latest.get('premium_ccy') != 'ETH'
                    or latest.get('native_quantity_unit') != 'CONTRACTS' or latest.get('quote_source') != 'observed'):
                raise OkxHistoryUnavailable('OPTION_PRICE_OR_QUANTITY_UNIT_UNRESOLVED')
            bid, ask = exact(latest['bid_price']), exact(latest['ask_price'])
            exact(latest['bid_quantity']); exact(latest['ask_quantity'])
            if bid >= ask:
                raise OkxHistoryUnavailable('crossed option quote')
            dte = Decimal(revision['expiry_ms']-at)/Decimal(86400000)
            if filters.get('dte_min') is not None and dte < Decimal(str(filters['dte_min'])):
                continue
            if filters.get('dte_max') is not None and dte > Decimal(str(filters['dte_max'])):
                continue
            right = filters.get('option_type')
            if right is not None and revision['option_right'] != {'call': 'C', 'put': 'P', 'C': 'C', 'P': 'P'}.get(right):
                continue
            output.append(dict(revision, **{k: v for k, v in latest.items() if k not in revision},
                               dte=dte, economic_conversion=False))
        import pandas as pd
        return pd.DataFrame(output)


class HistoricalOptionEvents:
    def __init__(self, *, storage_root=None):
        self.storage_root = _root(storage_root)

    def iter_batches(self, *, venue, instruments, start_date, end_date, end_exclusive,
                     event_kind, snapshot_id=None, check_val=True, target_bytes=1024**2):
        import pyarrow.parquet as pq
        from pathlib import Path
        from .okx_archive import _sha
        start, end = _utc_ms(start_date), _utc_ms(end_date)
        if (venue != 'OKX' or end_exclusive is not True or check_val is not True or start >= end
                or not isinstance(instruments, (list, tuple)) or not 1 <= len(instruments) <= 64
                or event_kind not in {'book', 'quote', 'trade', 'expiry'}
                or type(target_bytes) is not int or not 65536 <= target_bytes <= 8*1024**2):
            raise OkxHistoryUnavailable('explicit bounded option event request required')
        if event_kind in {'book','quote'}:
            from .okx_derivative_books import derivative_identity,quote_row,quote_schema
            from .okx_replay import HistoricalOrderBook
            from .okx_books import _levels_at
            if len(set(instruments))!=len(instruments) or any((r:=derivative_identity(n)) is None or r['inst_type']!='OPTION' for n in instruments):
                raise OkxHistoryUnavailable('explicit ETH coin options only')
            for name in instruments:
                with HistoricalOrderBook(storage_root=self.storage_root).open_replay(venue='OKX',instruments=[name],
                        start_date=start_date,end_date=end_date,end_exclusive=True,depth=100,check_val=True,
                        target_bytes=target_bytes,snapshot_id=snapshot_id) as replay:
                    # Quote rows carry identity/provenance fields even when
                    # the source book is thin; cap row count independently.
                    row_cap=65536 if event_kind=='book' else max(1,target_bytes//2048)
                    for batch in replay.iter_batches(max_rows=row_cap):
                        if event_kind=='book':
                            yield batch
                        else:
                            import pyarrow as pa
                            rows=[quote_row(name,batch.column('event_ts_ms')[i].as_py(),
                                _levels_at(batch.column('bids'),i),_levels_at(batch.column('asks'),i),
                                source_cursor=__import__('json').dumps([replay.reader.snapshot_id,
                                    batch.column('segment_ordinal')[i].as_py(),batch.column('member_ordinal')[i].as_py(),
                                    batch.column('row_offset')[i].as_py()],separators=(',',':')),
                                snapshot_id=replay.reader.snapshot_id) for i in range(batch.num_rows)]
                            # BBO output is smaller than its already bounded source
                            # state batch; still enforce the independent byte cap.
                            table=pa.Table.from_pylist(rows,schema=quote_schema())
                            if table.get_total_buffer_size()>target_bytes:
                                raise OkxHistoryUnavailable('OPTION_QUOTE_BATCH_TOO_LARGE')
                            for output in table.to_batches():yield output
            return
        bundle, _ = resolve(self.storage_root, snapshot_id)
        refs = [r for r in bundle.get('option_event_series', []) if r['kind'] == event_kind
                and r['instrument'] in instruments and r['start_ms'] <= start < end <= r['end_ms']]
        if {r['instrument'] for r in refs} != set(instruments):
            raise OkxHistoryUnavailable('OPTION_EVENT_SCOPE_NOT_RELEASED; no proxy fallback')
        for series in refs:
            previous = None
            for ref in series['parts']:
                relative = Path(ref['path']); path = self.storage_root/relative
                if (relative.is_absolute() or '..' in relative.parts or path.is_symlink()
                        or not path.resolve().is_relative_to(self.storage_root) or _sha(path) != ref['sha256']):
                    raise OkxHistoryUnavailable('option event part identity/path changed')
                for parent in path.parents:
                    if parent == self.storage_root:
                        break
                    if parent.is_symlink():
                        raise OkxHistoryUnavailable('symlink in option event reference')
                with pq.ParquetFile(path) as reader:
                    for group in range(reader.num_row_groups):
                        if reader.metadata.row_group(group).total_byte_size > 8*1024**2:
                            raise OkxHistoryUnavailable('option event input group exceeds bound')
                        table = reader.read_row_group(group, use_threads=False)
                        if table.get_total_buffer_size() > 8*1024**2:
                            raise OkxHistoryUnavailable('option event decoded group exceeds bound')
                        import pyarrow as pa
                        for row in table.to_pylist():
                            if not start <= row['event_ts_ms'] < end:
                                continue
                            stamp = row['event_ts_ms']
                            order = (stamp, row.get('source_order', 0))
                            if (row['instrument'] != series['instrument'] or row.get('quote_source') != 'observed'
                                    or row.get('venue') != 'OKX' or row.get('known_from_ms', -1) < stamp
                                    or row.get('event_kind') != event_kind
                                    or (previous is not None and order <= previous)):
                                raise OkxHistoryUnavailable('observed option event profile mismatch')
                            previous = order
                            output = pa.Table.from_pylist([row], schema=table.schema)
                            if output.get_total_buffer_size() > target_bytes:
                                raise OkxHistoryUnavailable('STATE_FRAME_TOO_LARGE')
                            yield output.to_batches()[0]


historical_instrument_rules = HistoricalInstrumentRules
historical_option_chain = HistoricalOptionChain
historical_option_events = HistoricalOptionEvents
