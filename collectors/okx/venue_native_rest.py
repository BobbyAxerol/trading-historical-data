"""Exact native 1m alternative to archives missing base/quote quantities.

Reuse the existing durable raw→Parquet→SQLite cursor/revision implementation.
No downloader, lifecycle override, float tolerance, archive-volume splice,
publication or execution grant is introduced by this additive source module.
"""
from dataclasses import dataclass

from .venue_bars import MINUTE, Instrument, normalize_candle, require
from .venue_journal import DAILY, VenueJournal, encoded

CORE5 = ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE')


@dataclass(frozen=True)
class MinuteRequest:
    kind: str
    instrument: dict
    start_ms: int
    end_ms: int

    @property
    def path(self):
        return DAILY

    def params(self, cursor=None):
        inst = Instrument(**self.instrument).validate()
        allowed = inst.inst_id in {base + '-USDT-SWAP' for base in CORE5} | {'BTC-USDT', 'ETH-USDT'} or (
            inst.inst_type == 'FUTURES' and inst.base in {'BTC', 'ETH'} and inst.quote == 'USD')
        require(self.kind == 'minute' and allowed, 'VENUE_NATIVE_MINUTE_EXPLICIT_SCOPE')
        require(type(self.start_ms) is int and type(self.end_ms) is int
                and 0 < self.start_ms < self.end_ms
                and self.start_ms % MINUTE == self.end_ms % MINUTE == 0,
                'VENUE_NATIVE_MINUTE_HALF_OPEN_WINDOW')
        upper = self.end_ms if cursor is None else int(cursor)
        require(self.start_ms < upper <= self.end_ms and upper % MINUTE == 0,
                'VENUE_NATIVE_MINUTE_CURSOR')
        return dict(instId=inst.inst_id, bar='1m', limit='300',
                    after=str(upper), before=str(self.start_ms - 1))

    def normalize(self, original, *, observed_ms, source_sha256):
        row = normalize_candle(original, Instrument(**self.instrument), interval='1m',
                               observed_ms=observed_ms, source_sha256=source_sha256)
        if row is not None:
            row.update(raw_json=encoded(original).decode(), series_kind='minute')
        return row


class NativeMinuteJournal(VenueJournal):
    """Private native minute schema; original V02 request profiles unchanged."""
    REQUEST_TYPE = MinuteRequest
    PAGE_LIMITS = {'minute': 300}
