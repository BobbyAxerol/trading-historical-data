"""Single ordinary-slot chain: offline fixtures -> publication -> exact plans.

The slot stays held while the main agent applies the admitted apply_patch
plans. A signed-by-content patch receipt enables the SAME pending closeout,
not a retry or another reservation. Native Docker workers are never started.
"""
import hashlib
import os
from pathlib import Path
import sqlite3
import time
from tools.okx_overnight import f_finish_activation as a
from tools.okx_overnight import f_finish_f3w_budget as b,f_finish_f3w_host as h
from tools.okx_overnight import f_finish_f3w_prep as prep,f_finish_f3w_control as control
from tools.okx_overnight import f3w_env_host as env
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight.n02_tests import normal_slot

def run():
    assert os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
    assert os.environ.get('PRIMUS_HMD_FINISH_F_APPROVED')=='approved'
    normal_slot();b.authority()
    if prep.run()!=0:return 1
    if control.run()!=0:return 1
    try:
        env.prepare()
        marker=env.FOLDER/'apply-patch-verified.json'
        session=env.Session()
        while not marker.exists():
            session.guard();time.sleep(15)
        receipt=a.document(marker);expected={c['path']:c['after_sha256']
            for item in a.document(env.FOLDER/'prepared.json')['users'].values() for c in item['plan']['changes']}
        assert receipt==dict(status='ACTUAL_EXACT_APPLY_PATCH_VERIFIED',sha256=expected)
        for path,pin in expected.items():
            # Thanhvuong's exact files are authenticated by the own-user
            # installation unit; Bobby cannot read its private home directly.
            if path.startswith('/home/bobby/'):
                assert hashlib.sha256(Path(path).read_bytes()).hexdigest()==pin
        return env.finish()
    except BaseException as exc:
        with sqlite3.connect(b.ROOT/'budget.sqlite',isolation_level=None) as db:
            pending=db.execute('SELECT state FROM reservations WHERE token=?',(b.TOKEN,)).fetchone()
            if pending and pending[0]=='PENDING':
                b.settle(db,binding=a.document(a.RUN/'activation.json')['config_sha256'],token=b.TOKEN,
                    actual=b.RESERVATION,outcome='FAILED',fault='ENV_STOP_RETAINED',now_ms=int(time.time()*1000))
        exclusive_json(b.ROOT/'env-dispatch-failure.json',dict(error_type=type(exc).__name__,reason=str(exc)[:500],
            finished_epoch=time.time(),retry_authority=False))
        return 1

if __name__=='__main__':raise SystemExit(run())
