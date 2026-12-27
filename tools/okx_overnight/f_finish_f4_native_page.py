"""Immutable ONE-page F4 plans for native trades and Nitro 1m/UTC daily.

Syntax/window bounds only, NOT published membership or frontier authority.
The host must prove the plan against its pinned accepted snapshot and the
original journal's next cursor. No normalizer, journal, GET or timer here.
"""
from dataclasses import dataclass
import hashlib
import re

from collectors.okx.core_history import HistoryRequest, PATHS
from collectors.okx.liquidity_pilot.liquidity import spread_id, validate_request
from collectors.okx.venue_bars import DAY, MINUTE, require
from collectors.okx.venue_journal import encoded

ETH_TRADES = frozenset(('ETH-USDT', 'BETH-ETH', 'ETH-USDT-SWAP', 'ETH-USD-SWAP'))
NITRO_DAILY = '/api/v5/market/sprd-history-candles'


@dataclass(frozen=True)
class NativePage:
    kind: str
    identity: str
    start_ms: int
    end_ms: int
    cursor: int | str | None = None

    def request(self):
        if self.kind == 'rfq_packages':
            require(self.identity == 'ETH'
                and type(self.start_ms) is type(self.end_ms) is int
                and 0 < self.start_ms < self.end_ms <= self.start_ms+14*DAY
                and (self.cursor is None or type(self.cursor) is str
                    and re.fullmatch('[1-9][0-9]{0,29}', self.cursor)),
                'F4_PAGE_RFQ_ETH_EXACT_WINDOW_AND_OPAQUE_NATIVE_ID_NOT_TIMESTAMP')
            params = dict(limit='100')
            if self.cursor is not None:params['endId'] = self.cursor
            path = '/api/v5/rfq/public-trades';validate_request(path, params)
            return path, params
        require(type(self.start_ms) is type(self.end_ms) is int
            and 0 < self.start_ms < self.end_ms
            and (self.cursor is None or type(self.cursor) is int and 0 < self.cursor < 10**16),
            'F4_PAGE_EXACT_POSITIVE_WINDOW_AND_NATIVE_CURSOR_NOT_BOOL')
        if self.kind == 'trades':
            require(self.identity in ETH_TRADES and self.end_ms-self.start_ms <= 300*MINUTE,
                'F4_PAGE_ONLY_EXPLICIT_ETH_NATIVE_TRADES_FINITE_WINDOW')
            request = HistoryRequest('trades', self.identity, self.start_ms, self.end_ms)
            # Native timestamp seek ONCE; subsequent cursor is a trade ID, NOT
            # a timestamp. Never infer timestamp+1 or collapse same-ms trades.
            return PATHS['trades'], request.params(self.cursor)
        step=MINUTE if self.kind=='candles_1m' else DAY
        require(self.kind in {'candles_1m','candles_1Dutc'} and spread_id(self.identity) == self.identity
            and self.start_ms % step == self.end_ms % step == 0
            and self.end_ms-self.start_ms <= (8*MINUTE if step==MINUTE else 2*DAY)
            and (self.cursor is None or self.start_ms < self.cursor <= self.end_ms),
            'F4_PAGE_NITRO_EXACT_UTC_DAILY_OVERLAP_PLUS_NEW_DAY')
        params = dict(sprdId=self.identity, bar='1m' if step==MINUTE else '1Dutc', limit='100',
            after=str(self.end_ms if self.cursor is None else self.cursor))
        validate_request(NITRO_DAILY, params)
        return NITRO_DAILY, params

    def series(self):
        from tools.okx_overnight.f_finish_f4_pauses import Series
        self.request()
        if self.kind == 'rfq_packages':
            return Series('liquidity', 'okx_rfq_public_executions_v1', 'packages', 'ETH')
        return Series('core', 'okx_core_history_v1', 'trades', self.identity) if self.kind == 'trades' else (
            Series('liquidity', 'okx_nitro_market_history_v1', self.kind, self.identity))

    def item(self):
        path, params = self.request()
        return hashlib.sha256(encoded([path, params])).hexdigest()

    def admit(self, *, now_ms, spreads):
        self.request()
        require(type(now_ms) is int and self.end_ms <= now_ms-2*MINUTE,
            'F4_PAGE_NO_OPEN_OR_FUTURE_WINDOW')
        if self.kind == 'rfq_packages':
            require(self.end_ms <= now_ms-15*MINUTE,
                'F4_PAGE_RFQ_MODELED_PUBLICATION_LAG_NOT_FUTURE_OR_RECENT_EXECUTIONS')
        if self.kind in {'candles_1m','candles_1Dutc'}:
            require(type(spreads) is tuple and self.identity in spreads,
                'F4_PAGE_NITRO_REQUIRES_ORIGINAL_RELEASED_SPREAD_MEMBERSHIP')
        return self.series()
