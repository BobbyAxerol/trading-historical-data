"""One finite, owner-approved R continuation. Never retries a release attempt.

Poll only metadata until the existing converter settles/exits. Preserve all
source/manifest/wheel pins; invoke R once, never queue another capture/batch.
"""
import argparse
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time


def decision(ledger, receipt, candidate, controller_active):
    completed=ledger.get('completed')
    if not isinstance(completed,dict) or len(completed)>60:return 'STOP_INVALID_LEDGER'
    status=ledger.get('status')
    if status=='COMPLETE':
        if len(completed)!=60 or candidate.get('status')!='PRIVATE_NATIVE_ETH_DERIVATIVES30_PASS':
            return 'STOP_MISSING_ACCEPTANCE'
        if receipt.get('attempt')!=ledger.get('attempts') or receipt.get('success') is not True:
            if controller_active and receipt.get('attempt')!=ledger.get('attempts'):
                return 'WAIT_RECEIPT_FINALIZATION'
            return 'STOP_UNCLEAN_COMPLETE_RECEIPT'
        return 'WAIT_CONTROLLER_EXIT' if controller_active else 'READY'
    if status=='RUNNING':return 'WAIT_BATCH' if controller_active else 'STOP_UNCLEAN_CONTROLLER_EXIT'
    if status=='STOPPED':
        if controller_active and receipt.get('attempt')!=ledger.get('attempts'):
            return 'WAIT_RECEIPT_FINALIZATION'
        clean=(receipt.get('attempt')==ledger.get('attempts') and receipt.get('error','').startswith(
            'CheckpointLeaseYield: CHECKPOINT_LEASE_YIELD'))
        if clean and controller_active:return 'WAIT_CLEAN_LEASE'
        return 'STOP_UNCLEAN_OR_OPERATOR_PAUSE'
    return 'STOP_INVALID_LEDGER'


def locks_free(paths):
    with ExitStack() as stack:
        try:
            for path in paths:
                handle=stack.enter_context(Path(path).open('r+'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:return False
    return True


def file_sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda:f.read(1024**2),b''):h.update(block)
    return h.hexdigest()


def validate_pins(config):
    for path,expected in config['pins'].items():
        if file_sha(path)!=expected:raise RuntimeError('R pinned input/source changed: '+path)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config');parser.add_argument('config_sha256');args=parser.parse_args()
    if os.getuid()!=1000 or os.environ.get('PRIMUS_HMD_OKX_DERIVATIVE_RELEASE_APPROVED')!='approved':
        raise SystemExit('fixed Bobby/R owner approval required')
    if file_sha(args.config)!=args.config_sha256:raise RuntimeError('R queue configuration changed')
    config=json.loads(Path(args.config).read_text());validate_pins(config)
    root=Path(config['candidate_root']);repo=Path(config['repo'])
    deadline=dt.datetime.fromisoformat(config['batch_deadline_utc']).timestamp()
    previous=None;pending_receipt=None;pending_since=0
    while time.time()<deadline:
        ledger=json.loads((root/'ledger.json').read_text())
        read=lambda n:json.loads((root/n).read_text()) if (root/n).is_file() else {}
        active=subprocess.run(['systemctl','is-active','--quiet',config['controller_unit']],check=False).returncode==0
        state=decision(ledger,read('attempt-result.json'),read('candidate-result.json'),active)
        if state=='WAIT_RECEIPT_FINALIZATION':
            if pending_receipt!=ledger.get('attempts'):
                pending_receipt=ledger.get('attempts');pending_since=time.monotonic()
            elif time.monotonic()-pending_since>60:
                raise RuntimeError('missing final receipt after60seconds; no R invocation')
        else:pending_receipt=None
        if state!=previous:
            print(json.dumps(dict(status=state,completed=len(ledger.get('completed',{})),total=60,
                  at_utc=dt.datetime.now(dt.timezone.utc).isoformat())),flush=True);previous=state
        if state.startswith('STOP_'):raise RuntimeError(state+'; no heavy/release retry')
        if state=='READY':
            validate_pins(config)
            if not locks_free(read('packet.json')['locks']):
                time.sleep(30);continue
            # Readiness may be rechecked, but R itself is invoked ONCE. Its own
            # metadata plan, full source acceptance and locks remain mandatory.
            print('R_SINGLE_INVOCATION_START',flush=True)
            result=subprocess.run(['/usr/bin/python3','-I','-B',str(repo/'tools/release_okx_derivatives30.py'),
                                   '--run-approved'],cwd=repo,check=False)
            if result.returncode:raise RuntimeError('R stopped/failed; retain receipts, no automatic retry')
            print('R_SINGLE_INVOCATION_FINISHED',flush=True);return
        time.sleep(30)
    raise RuntimeError('original batch deadline expired; no extension/restart/publication')


if __name__=='__main__':main()
