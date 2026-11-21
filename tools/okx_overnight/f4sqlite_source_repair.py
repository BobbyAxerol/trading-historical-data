"""User-directed source correction within remaining original caps; no starts.

This is not a replacement market/measurement authority. It can reserve only
100 CPU-seconds for source/fixtures/report, never native or matching workers.
"""
import hashlib
import json
import os
import resource
import signal
import sys
import time
from pathlib import Path
from tools.okx_overnight import f4sqlite_authority as parent,f4fit_control as ctl
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight.authority import exclusive_json,exclusive_bytes

FIRST=1795251672
DEADLINE=FIRST+1800
ROOT=ctl.activation.RUN/'f4-sqlite-source-repair-20261121-v1'
TOKEN=hashlib.sha256(b'F4-SQLITE-SOURCE-REPAIR-20261121-100CPU-ONCE').hexdigest()
PREP=finite.costs(cpu_millis=100000,read_bytes=finite.GIB,output_bytes=16*1024**2)
TABLE='f4_sqlite_source_repair_20261121'
OWNER='thì bạn k làm luôn đi còn chờ gì nữa nhỉ?: Bước cần làm tiếp là sửa fixture, hoàn tất chẩn đoán SQLite/ACK rồi mới chạy matching và định giá pipeline. Lượt hiện tại không cho phép tự retry.'
CLOSEOUT='62ade2c13621a7f9943312b3cbda90537a43fae205a8fb471ecd4577ae88c668'


def profile(cpu):
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=finite.GIB)
    resource.setrlimit(resource.RLIMIT_CPU,(cpu,cpu+1));signal.alarm(max(1,int(DEADLINE-time.time())))
    assert FIRST<=time.time()<DEADLINE and os.getuid()==os.geteuid()==1000


def begin():
    profile(9)
    source=ctl.read(ctl.activation.REPO/'tools/okx_overnight/f4sqlite_source_repair.py')
    import subprocess
    assert subprocess.check_output(['git','show','HEAD:tools/okx_overnight/f4sqlite_source_repair.py'],timeout=15)==source
    raw=ctl.read(ctl.activation.RUN/parent.ROOT_NAME/'completion.json')
    assert ctl.sha(raw)==CLOSEOUT
    previous=json.loads(raw);assert previous['outcome']=='FAILED' and previous['finite']['pending']==0
    assert not list((ctl.activation.RUN/parent.ROOT_NAME).glob('native-*-*g/native-start-intent.json'))
    assert not list((ctl.activation.RUN/parent.ROOT_NAME).glob('full-density-*/*/intent.json'))
    assert ctl.sha(ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==parent.MANIFEST
    with ctl.original_db() as db:
        parent.authority(db)
        row=db.execute('SELECT state,actual FROM reservations WHERE token=?',(parent.TOKEN,)).fetchone()
        assert row[0]=='FAILED' and json.loads(row[1])==parent.PREP
        before=finite.status(db,binding=parent.BINDING,now_ms=ctl.now())
        assert before['pending']==0 and before['stop_reason'] is None
        original=ctl.doc(ctl.activation.RUN/'f4-production-completion-20261118-v1/authority.json')
        whole={k:original['whole_amended_before'][k]+before['charged'][k]-
            original['original_ledger_before']['charged'][k] for k in parent.WHOLE_CAPS}
        assert all(whole[k]+PREP[k]<=parent.WHOLE_CAPS[k] for k in whole)
        ROOT.mkdir(mode=0o700)
        from tools.okx_overnight.f4r_authority import immutable_record
        body=dict(owner_approval=OWNER,first_epoch=FIRST,deadline_epoch=DEADLINE,
            source_sha256=ctl.sha(source),predecessor_completion_sha256=CLOSEOUT,
            costs=PREP,native_starts=0,matching_starts=0,market_starts=0,
            original_caps_changed=False,old_costs_reset=False)
        with finite.transaction(db):pin=immutable_record(db,TABLE,body)
        exclusive_json(ROOT/'authority.json',dict(body,sha256=pin,finite_before=before,whole_before=whole))
        finite.reserve(db,binding=parent.BINDING,token=TOKEN,stage='F4',kind='PREP',
            source_sha=ctl.sha(source),budget=PREP,now_ms=ctl.now(),temp_peak_bytes=16*1024**2)
    print(json.dumps(dict(status='SOURCE_ONLY_RESERVED_WITHIN_OLD_CAPS',root=str(ROOT),costs=PREP)))


def pending():
    assert FIRST<=time.time()<DEADLINE
    with ctl.original_db() as db:
        finite._meta(db,parent.BINDING,ctl.now());rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
        assert len(rows)==1 and hashlib.sha256(rows[0][0].encode()).hexdigest()==rows[0][1]
        doc=json.loads(rows[0][0]);assert doc['owner_approval']==OWNER and doc['costs']==PREP
        row=db.execute('SELECT state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
        assert row[0]=='PENDING' and json.loads(row[1])==PREP


def diagnose():
    profile(9);pending()
    from tools.okx_overnight.f4sqlite_diagnostic import probe
    result=probe();exclusive_json(ROOT/'diagnostic.json',result);print(json.dumps(result))


def close():
    profile(9);pending()
    proof=ctl.doc(ROOT/'regression.json')
    passed=proof['status']=='PASS' and proof['skipped']==0 and ctl.doc(ROOT/'diagnostic.json')['status']=='ACTIONABLE_SOURCE_DEFECTS_REPRODUCED'
    assert ctl.sha(ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==parent.MANIFEST
    with ctl.original_db() as db:
        finite.settle(db,binding=parent.BINDING,token=TOKEN,actual=PREP,
            outcome='PASS' if passed else 'FAILED',fault=None if passed else 'SOURCE_REGRESSION_FAILED',
            now_ms=ctl.now(),temp_peak_bytes=16*1024**2)
        status=finite.status(db,binding=parent.BINDING,now_ms=ctl.now())
    exclusive_json(ROOT/'completion.json',dict(status='SOURCE_ONLY_PASS_NOT_NATIVE_OR_MATCHING' if passed else 'FAILED',
        finite=status,provider_requests=0,matching_starts=0,native_starts=0,market_starts=0,
        old_packet_retried=False,manifest_sha256=parent.MANIFEST,updater_commissioned=False))
    print(json.dumps(dict(status='PASS_SOURCE_ONLY' if passed else 'FAILED',pending=status['pending'],
        charged_cpu_seconds=status['charged']['cpu_millis']/1000)))


if __name__=='__main__':
    assert sys.argv[1:] in (['begin'],['diagnose'],['close'])
    globals()[sys.argv[1]]()
