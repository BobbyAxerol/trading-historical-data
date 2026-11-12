"""Finite T1 pilot inspection. Exact S1 catalog input; no publication/pruning."""
import csv
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import stat
import zipfile

from .catalog import QualificationError, decode_catalog, safe_download_url
from .history_ingest import encoded
from .nonbook_archive_plan import plan_nonbook_archives
from .numeric_archive import sha

INVENTORY = 'adfbe58ac7f50c94573436778e9d89d453ab533663cec8f1c33eed7d7159fdeb'
S1_RESULT = '8cc9e9a142d66944ab80d3289a285991a8ade162d0ff12b4dc50cded00a3aec6'


def require(ok, why):
    if not ok:
        raise QualificationError(why)


def inventory(root, expected_catalog_hashes=None):
    root = Path(root)
    require(sha(root/'result.json') == S1_RESULT, 'T1_S1_TERMINAL_PIN')
    paths = sorted(root.glob('catalog-*.json'))
    require(len(paths) == 37 and all(not p.is_symlink() and p.stat().st_size <= 2*1024**2 for p in paths),
            'T1_EXACT_BOUNDED_CATALOG_INPUTS')
    hashes = {p.name:sha(p) for p in paths}
    require(expected_catalog_hashes is None or hashes == expected_catalog_hashes, 'T1_CATALOG_PIN_DRIFT')
    documents, urls = [], {}
    for path in paths:
        doc = json.loads(path.read_bytes())
        require(decode_catalog(doc['raw'], doc['request']['params']) == doc['result'], 'T1_CATALOG_DECODE_DRIFT')
        documents.append(doc)
        params = doc['request']['params']
        for outer in doc['raw']:
            for group in outer['details']:
                for source in group['groupDetails']:
                    scope = group.get('instId') if params['instType'] == 'SPOT' else group.get('instFamily')
                    # Locate by the same exact normalized catalog identity; never guess a URL.
                    for item in doc['result']['files']:
                        if item['filename'] == source['filename'] and item['scope'] == scope:
                            key, url = item['logical_file_key'], source['url']
                            safe_download_url(url)
                            require(key not in urls or urls[key] == url, 'T1_CONFLICTING_LOCATOR')
                            urls[key] = url
    plan = plan_nonbook_archives(documents)
    require(hashlib.sha256(encoded(plan['files'])).hexdigest() == INVENTORY, 'T1_EXACT_INVENTORY_PIN')
    tasks = [{**{k:item[k] for k in ('logical_file_key','module','inst_type','scope','bucket_ms','filename')},
              'url_sha256':hashlib.sha256(urls[item['logical_file_key']].encode()).hexdigest()}
             for item in plan['files']]
    return plan, tasks, {t['logical_file_key']:urls[t['logical_file_key']] for t in tasks}, hashes


def inspect_zip(path, *, guard, max_expanded=2*1024**3, max_rows=10000000):
    """Read ALL rows/EOF/CRC, record exact observed headers, without extracting.

    Inspection is not schema, units, overlap or quantity qualification. Samples
    are public source data only. Bounded physical line/record/member sizes.
    """
    path = Path(path)
    require(not path.is_symlink() and path.stat().st_size <= 256*1024**2, 'T1_INSPECT_RAW_CAP')
    before = sha(path)
    members, names, total, rows = [], set(), 0, 0
    old = csv.field_size_limit(65536)
    try:
        with zipfile.ZipFile(path) as archive:
            infos = archive.infolist()
            require(1 <= len(infos) <= 4096 and sum(i.file_size for i in infos) <= max_expanded,
                    'T1_INSPECT_EXPANSION_CAP')
            for info in infos:
                guard()
                name = PurePosixPath(info.filename)
                require(not name.is_absolute() and '..' not in name.parts and '\\' not in info.filename
                    and not info.is_dir() and not info.flag_bits & 1 and str(name) not in names
                    and len(info.filename) <= 256 and name.suffix.lower() == '.csv'
                    and stat.S_IFMT(info.external_attr >> 16) in (0, stat.S_IFREG), 'T1_INSPECT_UNSAFE_MEMBER')
                names.add(str(name))
                with archive.open(info) as stream:
                    def lines():
                        nonlocal total
                        first = True
                        while True:
                            line = stream.readline(65537)
                            if not line:
                                return
                            total += len(line)
                            require(len(line) <= 65536 and total <= max_expanded, 'T1_INSPECT_LINE_OR_EXPANSION_CAP')
                            yield line.decode('utf-8-sig' if first else 'utf-8')
                            first = False
                    reader = csv.reader(lines(), strict=True)
                    header = next(reader, None)
                    require(header and 1 <= len(header) <= 24 and len(set(header)) == len(header)
                        and all(0 < len(c) <= 128 for c in header), 'T1_INSPECT_HEADER_CAP')
                    count, samples = 0, []
                    while True:
                        start = total
                        values = next(reader, None)
                        if values is None:
                            break
                        require(total-start <= 65536 and len(values) == len(header), 'T1_INSPECT_ROW_WIDTH_OR_SIZE')
                        count += 1; rows += 1
                        require(rows <= max_rows, 'T1_INSPECT_ROW_CAP')
                        if rows % 4096 == 0:
                            guard()
                        if count <= 2:
                            samples.append(values)
                    members.append(dict(name=info.filename, header=header, rows=count, samples=samples,
                        declared_bytes=info.file_size, crc_eof_checked=True))
        require(rows > 0 and sha(path) == before, 'T1_INSPECT_EMPTY_OR_RAW_CHANGED')
    finally:
        csv.field_size_limit(old)
    return dict(status='PILOT_INSPECTED_NOT_SCHEMA_OR_UNIT_QUALIFIED', raw_sha256=before,
        members=members, rows=rows, expanded_bytes=total, all_member_crc_eof_checked=True,
        schema_units_qualified=False, rest_overlap_qualified=False, consumer_released=False, raw_deleted=0)
