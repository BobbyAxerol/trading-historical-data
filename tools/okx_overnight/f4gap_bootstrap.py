"""Explicit recent metrics island; never reinterpret a contiguous frontier.

Pure plan/shape checks are not exchange, authority, index or release proof.
The host must join the immutable probe receipts, original financial authority
and current public snapshot before admitting this plan. Every capture still
passes the original native/raw/wire/grid/value auditors.
"""
from dataclasses import asdict, dataclass
import hashlib
import re

from collectors.okx.venue_bars import require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f4gap_authority as authority
from tools.okx_overnight.f4gap_probe import CORE5, KINDS, STEP


@dataclass(frozen=True)
class Bootstrap:
    start_ms: int
    end_ms: int
    watermark_end_ms: int
    observed_ms: int
    probe_sha256: str

    def validate(self, frontier, *, now_ms=None):
        require(frontier.kind in KINDS and frontier.instrument.inst_id in
            {base+'-USDT-SWAP' for base in CORE5}, 'F4GAP_ONLY_CORE5_FOUR_NATIVE_METRICS')
        require(all(type(v) is int and v > 0 for v in
            (self.start_ms, self.end_ms, self.watermark_end_ms, self.observed_ms))
            and self.start_ms % STEP == self.end_ms % STEP == self.watermark_end_ms % STEP == 0
            and self.end_ms-self.start_ms == 72*STEP
            and frontier.certified_end_ms < self.start_ms < self.end_ms
            <= self.watermark_end_ms
            and self.end_ms <= (self.observed_ms-120000)//STEP*STEP,
            'F4GAP_EXACT_NEW_SIX_HOUR_ISLAND_CLOSED_NO_OLD_GAP_BRIDGING')
        require(type(self.probe_sha256) is str and re.fullmatch('[0-9a-f]{64}',self.probe_sha256),
            'F4GAP_EXACT_PROBE_SHA256')
        if now_ms is not None:
            require(type(now_ms) is int and self.observed_ms <= now_ms
                and now_ms-120000-self.watermark_end_ms <= 1800000,
                'F4GAP_FRESH_NATIVE_WATERMARK_REQUIRED_NOT_LOCAL_CLOCK')
        return self

    def document(self):
        return dict(schema='HMD_F4_SOURCE_PROVEN_METRICS_BOOTSTRAP_V1',
            **asdict(self), proposal_sha256=authority.PROPOSAL,
            amendment_sha256=authority.AMENDMENT_SHA,
            source_history_complete=False, gap_disposition='SOURCE_UNRESOLVED',
            genuine_old_overlap=False, max_bootstraps_per_instrument=1,
            fresh_source_revalidation_required=True)


def from_document(body):
    require(type(body) is dict, 'F4GAP_EXACT_BOOTSTRAP_DOCUMENT')
    fields=('start_ms','end_ms','watermark_end_ms','observed_ms','probe_sha256')
    require(all(k in body for k in fields), 'F4GAP_ALL_BOOTSTRAP_FIELDS_REQUIRED')
    value=Bootstrap(**{k:body[k] for k in fields})
    require(encoded(value.document()) == encoded(body), 'F4GAP_NO_CHANGED_BOOTSTRAP_ANNOTATION')
    return value


def from_proof(proof, frontier, *, now_ms,require_fresh=True):
    require(type(proof) is dict and proof.get('schema')=='HMD_F4_SOURCE_GAP_PROBE_PROOF_V1'
        and proof.get('status')=='SOURCE_PROOF_ONLY_NOT_COMMISSIONING'
        and proof.get('faults')==[] and proof.get('closed_bar_lag_ms')==120000
        and proof.get('source_history_complete') is False
        and proof.get('consumer_released') is False
        and proof.get('updater_commissioned') is False,
        'F4GAP_SUCCESSFUL_ORIGINAL_PROBE_REQUIRED_NOT_EMPTY_OR_EOF')
    value=Bootstrap(proof['bootstrap_start_ms'],proof['bootstrap_end_ms'],
        proof['common_watermark_end_ms'],proof['observed_ms'],
        hashlib.sha256(encoded(proof)).hexdigest())
    require(type(require_fresh) is bool and type(now_ms) is int and proof['observed_ms']<=now_ms,
        'F4GAP_EXACT_PROBE_CLOCK_NO_FUTURE_EVIDENCE')
    return value.validate(frontier,now_ms=now_ms if require_fresh else None)


def gap(window):
    require(window.bootstrap is not None, 'F4GAP_EXPLICIT_BOOTSTRAP_REQUIRED')
    window.bootstrap.validate(window.frontier)
    return dict(instrument=window.frontier.instrument.inst_id, interval='5m',
        start_ms=window.frontier.certified_end_ms,end_ms=window.start_ms,
        bounds='[start,end)',source_disposition='SOURCE_UNRESOLVED',
        source_history_complete=False,fill_performed=False,eof=False,
        probe_sha256=window.bootstrap.probe_sha256)
