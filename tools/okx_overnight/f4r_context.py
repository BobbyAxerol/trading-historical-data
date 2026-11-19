"""Explicit, fixed generation selection; no latest discovery or file writes.

Legacy defaults remain available for immutable predecessor fixtures. A new
host invocation must name F4-R explicitly before importing its frozen source.
Every operational caller still authenticates the original authority/ledgers.
"""
import os
from pathlib import Path

KEY = 'PRIMUS_HMD_F4_CONTEXT'
NAME = 'F4R_20261119_STAGE2'
RM_NAME = 'F4RM_20261119_STAGE2'
CONTROL = Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1')


def selected(value=None):
    value = os.environ.get(KEY, '') if value is None else value
    if value not in ('', NAME, RM_NAME):raise ValueError('F4_EXPLICIT_KNOWN_CONTEXT_ONLY')
    return value in (NAME,RM_NAME)


def context():
    if not selected():return None
    if os.environ.get(KEY)==RM_NAME:
        from tools.okx_overnight import f4rm_authority as authority
        return dict(name=RM_NAME,root=CONTROL/'f4rm-20261119-v1',stage=CONTROL/'f4-stage-2',
            stage_name='f4-stage-2',first=authority.FIRST,deadline=authority.DEADLINE,
            token=authority.TOKEN,worker_token=authority.WORKER_TOKEN,manifest=authority.MANIFEST,
            origin=CONTROL/'f4-shared/canonical-origin-stage2.json',
            native_pair=('native-12-2g','native-13-1g'))
    from tools.okx_overnight import f4r_authority as authority
    return dict(name=NAME, root=CONTROL/'f4r-20261119-v1', stage=CONTROL/'f4-stage-2',
        stage_name='f4-stage-2', first=authority.FIRST, deadline=authority.DEADLINE,
        token=authority.TOKEN, worker_token=authority.WORKER_TOKEN, manifest=authority.MANIFEST,
        origin=CONTROL/'f4-shared/canonical-origin-stage2.json',
        #8 failed its full suite;9 is deliberately unused. This is the ONE
        # explicitly approved corrective pair, not newest-green discovery.
        native_pair=('native-10-2g', 'native-11-1g'))


def prefix():
    return f'import os;os.environ[{KEY!r}]={os.environ[KEY]!r};' if selected() else ''
