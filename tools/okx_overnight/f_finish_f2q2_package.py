"""Full existing-wheel fixture closure; no skipped or source-fallback readers."""
import hashlib
from pathlib import Path
import sys

from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_f2_package as old
from tools.okx_overnight import n03_package as metadata
from tools.okx_overnight import f_finish_owned_child_v2 as child

FIXTURES = ('liquidity.py','liquidity_parquet.py','reader_candidate.py')


def reader_program(wheel, source, *, tests=old.READER_TESTS, read_reserve=4*1024**3):
    source = Path(source)
    folder = source/'collectors/okx/liquidity_pilot'
    # Import the consumer first, then authenticate all legacy fixture aliases.
    # The fixture-only alias folder must never supersede the wheel's readers.
    return '''import sys,json,unittest,importlib.metadata
sys.path[:0]=%r
import data_loader,storage_manifest,loaders.okx_venue,loaders.okx_snapshot_catalog
from primus.historical_market_data import CryptoOKX1m
assert CryptoOKX1m is data_loader.CryptoOKX1m
assert all(m.__file__.startswith(%r) for m in (data_loader,storage_manifest,loaders.okx_venue,loaders.okx_snapshot_catalog))
sys.path.append(%r)
import liquidity,liquidity_parquet,reader_candidate
assert [m.__file__ for m in (liquidity,liquidity_parquet,reader_candidate)]==%r
versions={name:importlib.metadata.version(name) for name in ('duckdb','pandas','pyarrow')}
assert versions==%r,versions
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(status='F2Q2_EXACT_WHEEL_COMPLETE_FIXTURE_REGRESSION',tests=r.testsRun,
 failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped),codec_versions=versions)))
sys.exit(0 if r.wasSuccessful() and not r.skipped and r.testsRun>=42 else 1)
''' % ([str(wheel),str(source)],str(wheel)+'/',str(folder),
        [str(folder/name) for name in FIXTURES],old.CODECS,tuple(tests))


def reader_regression(storage, source, work, prepared, *, guard, charge, tests=old.READER_TESTS):
    storage,source,work=map(Path,(storage,source,work))
    wheel=storage/prepared['reader']['reference']['path']
    require(source.resolve()==source and work.resolve()==work and work.is_dir(),
        'F2Q2_PHYSICAL_FROZEN_SOURCE_AND_PRIVATE_WORK')
    for name in FIXTURES:
        require((source/'collectors/okx/liquidity_pilot'/name).is_file(),
            'F2Q2_COMPLETE_DYNAMIC_FIXTURE_CLOSURE')
    tmp=work/'_tmp';require(not tmp.exists(),'F2Q2_NEW_FIXTURE_TEMP');tmp.mkdir(mode=0o700)
    metadata.pinned(wheel,prepared['reader']['reference']['sha256'],maximum=2*old.MIB,
        guard=guard,charge=lambda size:charge('read_bytes',size))
    cost=child.child([sys.executable,'-I','-B','-c',reader_program(wheel,source,tests=tests)],
        work/'reader-fixtures.log',cwd=source,tmp=tmp,guard=guard,
        charge=lambda size:charge('read_bytes',size),read_reserve=read_reserve)
    report=metadata.last_json(work/'reader-fixtures.log',guard=guard,
        charge=lambda size:charge('read_bytes',size))
    require(report['status']=='F2Q2_EXACT_WHEEL_COMPLETE_FIXTURE_REGRESSION'
        and report['codec_versions']==old.CODECS and type(report['tests']) is int
        and report['tests']>=42 and all(type(report[k]) is int and report[k]==0
            for k in ('failures','errors','skipped')),
        'F2Q2_FULL_MATCHING_WHEEL_REGRESSION_ZERO_SKIP')
    return dict(fixtures=report,cost=cost,environment_changed=False,consumer_released=False)
