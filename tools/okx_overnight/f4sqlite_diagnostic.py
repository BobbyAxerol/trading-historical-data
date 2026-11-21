"""Generated fixtures only: prove source defects, not the old runtime cause."""
import json
import resource
import sqlite3
import time
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight import f4sqlite_authority as a, f4r_context as c


def probe():
    """Pure generated, in-memory evidence; no authority or runtime writes."""
    from tests.test_okx_finish_f4_worker import registration,acknowledgement,kernel,NOW,PIN
    from tools.okx_overnight import f_finish_f4_worker as w
    from collectors.okx.catalog import QualificationError
    original=RuntimeError('GENERATED_GUARD_STOP')
    db=sqlite3.connect(':memory:')
    def callback():raise original
    db.set_progress_handler(callback,1)
    try:
        db.execute('SELECT 1').fetchone()
        raise AssertionError('CALLBACK_MUST_STOP')
    except sqlite3.OperationalError as masked:
        assert masked is not original
        callback_mask=dict(masked_type=type(masked).__name__,original_type=type(original).__name__,
            sqlite_errorcode=masked.sqlite_errorcode,sqlite_errorname=masked.sqlite_errorname)
    finally:db.close()
    document=acknowledgement(epoch=NOW+.0005)
    try:
        w.ack(document,registration(),PIN,kernel(),now=NOW)
        raise AssertionError('LEGACY_PRE_READ_TIME_MUST_REFUSE_NEW_ACK')
    except QualificationError:pass
    assert w.ack(document,registration(),PIN,kernel(),now=NOW+.001)==document['container_id']
    return dict(status='ACTIONABLE_SOURCE_DEFECTS_REPRODUCED',generated_in_memory=True,
        sqlite_callback=callback_mask,ack_pre_read_clock_false_future=True,
        old_actual_root_cause='UNKNOWN_NOT_INFERRED_FROM_FIXTURE',provider_requests=0)


def diagnose():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4fit_control as ctl
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(25,30))
    assert time.time()<a.DEADLINE-5240
    # The failed one-shot remains consumed. A corrected import is NOT a retry grant.
    with ctl.original_db() as db:a.pending(db,now_ms=ctl.now())
    result=probe()
    exclusive_json(c.CONTROL/a.ROOT_NAME/'diagnostic.json',result)
    print(json.dumps(result))


if __name__=='__main__':diagnose()
