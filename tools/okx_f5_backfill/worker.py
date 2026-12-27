"""In-container pinned worker normalizing raw OKX Module-4 archives into verified Parquet + receipts."""
from __future__ import annotations

import argparse
from decimal import Decimal, localcontext
import gzip
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import tarfile
import time

from collectors.okx import core30, derivative_batch, derivative_fastpath, numeric_archive as num_mod
from collectors.okx.numeric_archive import (
    GIB,
    MEMBER,
    MIB,
    ArchiveError,
    Counted,
    atomic_json,
    sha,
)
from collectors.okx.venue_bars import require
from loaders.okx_archive import QualifiedBookState
from loaders.okx_derivative_books import derivative_identity, native_profile
from tools.okx_f5_backfill.state import GROUP_MAP, NORM_ROOT, check_host_floors

_DECIMAL_RE = re.compile(r'\d+(?:\.\d+)?(?:[eE][+-]?\d+)?')


def f5_numeric(value: str, encoding: str = 'i64'):
    """Exact decimal parser supporting OKX scientific notation (e.g. '4.4e-05') without rounding."""
    if not isinstance(value, str) or len(value) > 80 or not _DECIMAL_RE.fullmatch(value):
        raise ArchiveError('unsupported/nonfinite/negative native decimal')
    scale = 9 if encoding == 'i64' else 18
    with localcontext() as ctx:
        ctx.prec = 80
        dec = Decimal(value)
        if not dec.is_finite() or dec < 0:
            raise ArchiveError('unsupported/nonfinite/negative native decimal')
        scaled = dec.scaleb(scale)
        if scaled != scaled.to_integral_value():
            raise ArchiveError('native precision exceeds encoding; never round')
        integer = int(scaled)
    if encoding == 'i64':
        if integer > 2**63 - 1:
            raise ArchiveError('native magnitude exceeds int64; decimal profile required')
        return integer
    if len(str(integer)) > 38:
        raise ArchiveError('native magnitude exceeds Decimal128')
    return dec


def f5_messages(path, item, budget):
    """Stream tar/gzip archive identically to numeric_archive.messages, allowing valid final EOF JSON without trailing '\\n'."""
    names = set()
    with gzip.open(path, 'rb') as compressed:
        counter = Counted(compressed, budget)
        with tarfile.open(fileobj=counter, mode='r|') as archive:
            for ordinal, member in enumerate(archive):
                name = PurePosixPath(member.name)
                match = MEMBER.fullmatch(member.name)
                if (
                    not member.isfile() or name.is_absolute() or '..' in name.parts or '\\' in member.name
                    or member.name in names or ordinal >= 4096 or not match
                    or match['day'] != item['day'] or member.size > 32 * GIB
                ):
                    raise ArchiveError('unsafe/unqualified member')
                ident = match['id']
                kind = item['inst_type']
                valid = ident == item['product'] if kind in ('SPOT', 'SWAP') else bool(re.fullmatch(
                    r'ETH-USD-\d{6}' + (r'-\d+(?:\.\d+)?-[CP]' if kind == 'OPTION' else ''), ident))
                if not valid:
                    raise ArchiveError('member outside approved product')
                names.add(member.name)
                stream = archive.extractfile(member)
                with stream:
                    offset = 0
                    while True:
                        raw = stream.readline(4 * MIB + 1)
                        if not raw:
                            break
                        if len(raw) > 4 * MIB:
                            raise ArchiveError('oversized/nonterminated record')
                        if not raw.endswith(b'\n'):
                            if stream.read(1) != b'':
                                raise ArchiveError('oversized/nonterminated record')
                            yield ordinal, offset, ident, raw, member.name
                            break
                        yield ordinal, offset, ident, raw, member.name
                        offset += 1
        while counter.read(MIB):
            pass


class BoundedSnapshotMemberAudit(derivative_batch.MemberAudit):
    """Store at most one snapshot seed per (member, row_group) while auditing every row.

    OKX 2025 option archives emit every frame as action='snapshot' (~14M/day).
    Retaining 14M snapshot dicts OOMs at 4 GiB and breaks the 16 MiB day-index cap,
    while DerivativeBookReader only needs at most one seed snapshot per row group.
    """

    def accept(self, rows, group):
        for local, row in enumerate(rows):
            ordinal, offset, name, action, stamp, bids, asks = row
            if name != self.current:
                self.finish_member()
                if name in self.members or ordinal != len(self.members) or offset != 0:
                    raise ArchiveError('physical member identity/order/offset regression')
                identity = derivative_identity(name)
                if identity is None or identity['inst_type'] != self.item['inst_type']:
                    raise ArchiveError('unsupported native ETH derivative identity')
                self.current = name
                self.evidence = derivative_batch.BookEvidence()
                self.reference = QualifiedBookState(dict(native_profile(), evidence_sha256=self.item['raw_sha256']))
                self.prefix = hashlib.sha256()
                self.members[name] = dict(
                    ordinal=ordinal, first_ms=stamp, last_ms=stamp, groups=[], snapshots=[], rows=0
                )
            member = self.members[name]
            if ordinal != member['ordinal'] or offset != member['rows']:
                raise ArchiveError('non-contiguous physical member offset')
            if not member['groups'] or member['groups'][-1] != group:
                member['groups'].append(group)
            if action == 0 and (not member['snapshots'] or member['snapshots'][-1]['group'] != group):
                member['snapshots'].append(dict(group=group, local_row=local, ts_ms=stamp))
            self.evidence.accept(row, group, local)
            if (
                member['rows'] < 512
                and self.evidence.sides is not None
                and not self.evidence.metrics.get('crossed_candidate_states')
            ):
                actual = self.reference.apply(
                    action=action, bids=bids, asks=asks, cursor=(ordinal, offset), depth=100
                )
                expected = tuple(
                    tuple((p, *side[p]) for p in sorted(side, reverse=i == 0)[:100])
                    for i, side in enumerate(self.evidence.sides)
                )
                if actual != expected:
                    raise ArchiveError('independent native L100 reconstruction mismatch')
                self.prefix.update(json.dumps([offset, stamp, actual], separators=(',', ':')).encode() + b'\n')
            member['rows'] += 1
            member['last_ms'] = stamp
            self.rows += 1


def _item_from_receipt(receipt: dict) -> dict:
    group = GROUP_MAP[receipt['product']]
    raw_sha = receipt['raw_sha256']
    raw_bytes = int(receipt['raw_bytes'])
    logical_key = receipt.get('logical_file_key') or hashlib.sha256(
        f"{receipt['day']}:{receipt['product']}".encode('utf-8')
    ).hexdigest()
    if group.family_kind == 'core30':
        return {
            'day': receipt['day'],
            'product': group.name,
            'inst_type': group.inst_type,
            'raw_sha256': raw_sha,
            'raw_bytes': raw_bytes,
            'logical_file_key': logical_key,
        }
    return {
        'day': receipt['day'],
        'product': group.name,
        'inst_type': group.inst_type,
        'raw_sha256': raw_sha,
        'raw_bytes': raw_bytes,
        'status': 'CAPTURED',
        'consumer_released': False,
        'replay_qualified': False,
    }


def normalize_item(receipt: dict, *, norm_root: Path = NORM_ROOT, container_storage: Path = Path('/canonical')) -> dict:
    """Normalize one verified raw archive using battle-tested core30 or derivative_fastpath encoders."""
    import pyarrow as pa

    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    # Install exact exponent-aware decimal parser and EOF-tolerant streaming reader for 2025 OKX archives.
    num_mod.numeric = f5_numeric
    num_mod.messages = f5_messages
    core30.messages = f5_messages
    group = GROUP_MAP[receipt['product']]
    day = receipt['day']
    out_dir = norm_root / group.name / day
    summary_path = out_dir / 'worker-summary.json'

    if summary_path.is_file():
        existing = json.loads(summary_path.read_text(encoding='utf-8'))
        pq_path = Path(existing['parquet_path'])
        if (
            existing.get('raw_sha256') == receipt['raw_sha256']
            and pq_path.is_file()
            and pq_path.stat().st_size == existing['parquet_bytes']
            and sha(pq_path) == existing['parquet_sha256']
        ):
            return existing

    # Clean partial scratch dir only if no verified summary exists yet (never delete raw!).
    work_dir = norm_root / group.name / f'.{day}.{os.getpid()}.work'
    work_dir.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    if work_dir.exists():
        shutil.rmtree(work_dir)

    raw_path = Path(receipt['raw_path'])
    item = _item_from_receipt(receipt)
    budget = {'expanded': 0, 'expanded_cap': 64 * GIB}
    storage_probe = container_storage if container_storage.is_dir() else norm_root
    deadline = time.monotonic() + 7200

    def guard() -> None:
        require(time.monotonic() < deadline, 'F5_WORKER_DEADLINE')
        check_host_floors(storage=storage_probe, min_mem=1536 * MIB)

    guard()
    if group.family_kind == 'core30':
        prev_parse = core30.parse_message
        prev_evidence = core30.BookEvidence
        core30.parse_message = derivative_fastpath.parse_message
        core30.BookEvidence = derivative_fastpath.FastBookEvidence
        try:
            res = core30.normalize(raw_path, item, work_dir, budget, guard)
        finally:
            core30.parse_message = prev_parse
            core30.BookEvidence = prev_evidence
        pq_file = Path(res['part']['path'])
        pq_bytes = int(res['part']['bytes'])
        pq_sha = res['part']['sha256']
        rows = int(res['rows'])
        wall_sec = float(res['seconds'])
        cpu_sec = float(res['cpu_seconds'])
        peak_rss = int(res['peak_rss_kib'])
    else:
        derivative_fastpath.install(parallel=False)
        derivative_batch.MemberAudit = BoundedSnapshotMemberAudit
        day_doc = derivative_batch.normalize_day(raw_path, item, work_dir, budget, guard)
        pq_rel = day_doc['part']['path']
        pq_file = work_dir / pq_rel
        pq_bytes = int(day_doc['part']['bytes'])
        pq_sha = day_doc['part']['sha256']
        res_doc = json.loads((work_dir / 'result.json').read_text(encoding='utf-8'))
        rows = int(day_doc['rows'])
        wall_sec = float(res_doc['seconds'])
        cpu_sec = float(res_doc['cpu_seconds'])
        peak_rss = int(res_doc['peak_rss_kib'])

    if out_dir.exists():
        shutil.rmtree(out_dir)
    os.replace(work_dir, out_dir)

    final_pq = out_dir / pq_file.name
    # Update internal part path cleanly inside out_dir/result.json for core30 or derivative
    result_json = out_dir / 'result.json'
    rdoc = json.loads(result_json.read_text(encoding='utf-8'))
    if group.family_kind == 'core30':
        rdoc['part']['path'] = str(final_pq)
        atomic_json(result_json, rdoc)

    summary = {
        'status': 'NORMALIZED_VERIFIED',
        'day': day,
        'product': group.name,
        'dataset_id': group.dataset_id,
        'raw_sha256': receipt['raw_sha256'],
        'raw_bytes': int(receipt['raw_bytes']),
        'norm_dir': str(out_dir),
        'parquet_path': str(final_pq),
        'parquet_bytes': pq_bytes,
        'parquet_sha256': pq_sha,
        'rows': rows,
        'expanded_bytes': int(budget['expanded']),
        'wall_sec': wall_sec,
        'cpu_sec': cpu_sec,
        'peak_rss_kib': peak_rss,
        'completed_at_ms': int(time.time() * 1000),
    }
    atomic_json(summary_path, summary)
    return summary


def main(argv: list[str] | None = None) -> int:
    os.umask(0o027)
    p = argparse.ArgumentParser(description='Clean F5 offline Docker worker')
    p.add_argument('--receipt', required=True)
    args = p.parse_args(argv)
    receipt = json.loads(Path(args.receipt).read_text(encoding='utf-8'))
    out = normalize_item(receipt)
    print(json.dumps({
        'status': out['status'],
        'day': out['day'],
        'product': out['product'],
        'rows': out['rows'],
        'parquet_bytes': out['parquet_bytes'],
        'wall_sec': round(out['wall_sec'], 2),
        'peak_rss_kib': out['peak_rss_kib'],
    }, sort_keys=True), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
