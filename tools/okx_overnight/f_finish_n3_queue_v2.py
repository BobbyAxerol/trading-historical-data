"""Finite N3 normal-slot queue. No direct build fallback or worker retry."""
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from tools.okx_overnight import f_finish_f2q2_context as c
from tools.okx_overnight import f_finish_activation as a
from tools.okx_overnight.authority import exclusive_json

def main():
    assert os.getuid()==1000 and Path.cwd().resolve()==a.REPO
    c.authority(a.read(c.PACKET/'authority.json'),now=time.time())
    exclusive_json(c.ROOT/'queue-start.json',dict(epoch=time.time(),deadline=c.DEADLINE,
        normal_slot_required=True,stages=['F2Q2_NATIVE_PREP','F2Q2_PUBLICATION'],
        a1_retry=False,old_budgets_reset=False))
    def stop(*_):raise TimeoutError('N3_FIXED_10AM_DEADLINE')
    for sig in (signal.SIGTERM,signal.SIGALRM):signal.signal(sig,stop)
    signal.alarm(max(1,int(c.DEADLINE-time.time()-180)))
    process=None;failure=None
    try:
        for mode in ('prep','run'):
            assert time.time()<c.DEADLINE-300
            env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',PRIMUS_HMD_F2Q2_APPROVED='approved')
            argv=['/usr/local/bin/primus-build','--wait','--',
                '/home/bobby/pool_alpha/.venv/bin/python','-B','-m',
                'tools.okx_overnight.f_finish_f2q2_control',mode]
            exclusive_json(c.ROOT/('queue-'+mode+'-start.json'),dict(epoch=time.time(),argv=argv))
            # Blocking kernel flock/waitpid, not a tight polling token loop.
            with (c.ROOT/('queue-'+mode+'.log')).open('xb') as out:
                process=subprocess.Popen(argv,env=env,stdout=out,stderr=subprocess.STDOUT,start_new_session=True)
                code=process.wait(timeout=max(1,c.DEADLINE-time.time()-180))
            exclusive_json(c.ROOT/('queue-'+mode+'-terminal.json'),dict(epoch=time.time(),exit_code=code))
            assert code==0, 'N3_STAGE_FAILED_RETAINED_'+mode
        result=a.document(c.ROOT/'completion.json')
        assert result['consumer_released'] is True and result['failure'] is None
        exclusive_json(c.ROOT/'f3-handoff-ready.json',dict(epoch=time.time(),
            status='GENUINE_F2Q2_RELEASE_READY_FOR_EXPLICIT_F3_SUCCESSOR',
            next_stage_started=False,old_budgets_reset=False))
    except BaseException as exc:
        failure=dict(error_type=type(exc).__name__,reason=str(exc)[:300])
        if process is not None and process.poll() is None:
            # Only our direct process group; never another build-slot holder.
            try:os.killpg(process.pid,signal.SIGTERM)
            except ProcessLookupError:pass
            process.wait(timeout=15)
    finally:
        signal.alarm(0)
        exclusive_json(c.ROOT/'queue-terminal.json',dict(epoch=time.time(),failure=failure,
            status='STOP_RETAINED' if failure else 'F2_COMPLETE_NOT_ALL_F_COMPLETE'))
    return 1 if failure else 0

if __name__=='__main__':raise SystemExit(main())
