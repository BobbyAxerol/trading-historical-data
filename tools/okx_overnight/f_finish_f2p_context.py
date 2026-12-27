"""Additive publication-only authority. Never renew old worker/cost/clock."""
import hashlib
import json
import sqlite3
from pathlib import Path

from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_activation as a

GIB, MIB = 1024**3, 1024**2
ROOT = a.RUN.parent/'20261116-F2-P-v1'
OLD = a.RUN.parent/'20261116-F2-M-v1/worker-1'
FIRST = 1794848702
DEADLINE = 1794855902
AUTHORITY = '3d987e5daffeb5103ee79aa8076f75816eb354efe282d2574e3c9a32abd7203d'
MANIFEST = 'c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f'
RESULT = 'bf9ba4c6ac873d6669a034dd84b5685a67c77a2e5e230952e568a345aa053280'
CID = '37a4757dff88bafcbd24cd0cef8a96f25f579208c35e74cf44480ab787c2a3ec'
PREDECESSORS = ('20261115-F-v1', '20261116-F2-R-v1', '20261116-F2-M-v1')
CONFIG = a.REPO/'configs/okx_finish_f2p_20261116.json'
CAPS = dict(cpu_seconds=8000,read_bytes=48*GIB,output_bytes=6*GIB)
PREP = dict(cpu_seconds=1000,read_bytes=4*GIB,output_bytes=256*MIB)
PACKAGE = dict(cpu_seconds=6000,read_bytes=32*GIB,output_bytes=4*GIB)
CONTROL = dict(cpu_seconds=1000,read_bytes=12*GIB,output_bytes=256*MIB)


def authority(raw, *, now):
    value = json.loads(raw)
    require(hashlib.sha256(raw).hexdigest()==AUTHORITY
        and value['first_prep_epoch']==FIRST and value['deadline_epoch']==DEADLINE
        and FIRST<=now<DEADLINE-120 and value['added_caps']==CAPS
        and value['prep_caps']==PREP and value['package_caps']==PACKAGE
        and value['control_caps']==CONTROL
        and value['old_settlements_immutable'] is True
        and value['max_data_worker_starts']==value['provider_gets']==value['raw_deleted']==0
        and value['max_publication_starts']==1 and value['max_user_probe_starts']==4,
        'F2P_EXACT_OWNER_AUTHORITY_NO_NEW_DATA_WORKER_OR_CLOCK_RESET')
    return value


def accounting(raw, expected):
    require(hashlib.sha256(raw).hexdigest()==expected, 'F2P_OLD_ACCOUNTING_SNAPSHOT_SHA')
    pinned = json.loads(raw)
    require(set(pinned)==set(PREDECESSORS), 'F2P_THREE_HISTORICAL_LEDGERS_REQUIRED')
    for name in PREDECESSORS:
        path = a.RUN.parent/name/'budget.sqlite'
        with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True) as db:
            db.execute('BEGIN')
            current = {table:db.execute('SELECT * FROM '+table+' ORDER BY rowid').fetchall()
                for table in ('meta','reservations')}
        require(json.loads(json.dumps(current))==pinned[name]
            and all(row[5]!='PENDING' for row in current['reservations']),
            'F2P_EVERY_SETTLED_OLD_ROW_BYTE_VALUE_RETAINED')
    return dict(historical_ledgers=3,old_budgets_reset=False)


def bounded(raw, maximum):
    require(type(raw) is bytes and 0<len(raw)<=maximum, 'F2P_BOUNDED_METADATA')
    return json.loads(raw)
