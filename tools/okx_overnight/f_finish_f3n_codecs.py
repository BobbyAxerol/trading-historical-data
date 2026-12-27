"""Private offline codec overlay in the admitted existing container only.

No image/user/system environment changes. Original codecs remain untouched.
Full conservative2GiB input/decode reserve is carried by BOTH worker guards.
"""
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

GIB=1024**3
HOUSE=Path('/wheelhouse')
TARGET=Path('/output/native-deps')
PINS={
'pandas-2.3.3-cp312-cp312-manylinux_2_24_x86_64.manylinux_2_28_x86_64.whl':
'b3d11d2fda7eb164ef27ffc14b4fcab16a80e1ce67e9f57e19ec0afaf715ba89',
'pyarrow-24.0.0-cp312-cp312-manylinux_2_28_x86_64.whl':
'6165461f55ef6314f026de6638d661188e3455d3ec49834556a0ebbdbace18bb'}

def install():
    started=time.time()
    assert os.getuid()==1000 and not TARGET.exists()
    assert not any(x in sys.modules for x in ('pandas','pyarrow'))
    for name,pin in PINS.items():
        path=HOUSE/name;assert path.resolve()==path and path.is_file() and path.stat().st_size<64*1024**2
        assert hashlib.sha256(path.read_bytes()).hexdigest()==pin
    TARGET.mkdir(mode=0o700)
    command=[sys.executable,'-I','-B','-m','pip','install','--no-index','--no-deps',
        '--no-compile','--no-cache-dir','--disable-pip-version-check','--target',str(TARGET),
        *[str(HOUSE/name) for name in PINS]]
    # Existing offline/no-network container, one owned finite pip child.
    with Path('/output/codec-bootstrap.log').open('xb') as out:
        result=subprocess.run(command,stdin=subprocess.DEVNULL,stdout=out,
                              stderr=subprocess.STDOUT,timeout=90)
    assert result.returncode==0
    sys.path.insert(0,str(TARGET))
    versions={name:importlib.metadata.version(name) for name in ('duckdb','pandas','pyarrow')}
    assert versions=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'}
    allocated=sum(p.stat().st_blocks*512 for p in TARGET.rglob('*') if p.is_file())
    assert allocated<512*1024**2
    report=dict(status='F3N_PRIVATE_OFFLINE_CODECS_PASS_NOT_USER_ENVIRONMENT_CHANGE',
        versions=versions,pins=PINS,read_decode_reserved_bytes=2*GIB,allocated_bytes=allocated,
        wall_seconds=time.time()-started,global_environment_changed=False,user_environment_changed=False)
    with Path('/output/codec-bootstrap.json').open('x') as out:json.dump(report,out);out.flush();os.fsync(out.fileno())
