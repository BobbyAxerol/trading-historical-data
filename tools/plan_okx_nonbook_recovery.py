"""T1 retry evidence only; --check is the ONLY mode. Never launches/resumes."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check',required=True,action='store_true')
    parser.add_argument('--summary',action='store_true',help='omit per-file hashes from display only')
    args=parser.parse_args()
    repo=Path('/srv/primus/src/historical-market-data');sys.path.insert(0,str(repo))
    from collectors.okx.history_ingest import encoded
    from collectors.okx.nonbook_recovery import review
    from collectors.okx.numeric_archive import sha
    root=Path('/srv/primus/historical-market-data/state/okx_historical/phase_h06_nonbook/20261112-T1-v1')
    item=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',
        'primus-hmd-okx-nonbook-t1-20261112-v1-capture'],text=True,timeout=20))[0]
    state,config,host=item['State'],item['Config'],item['HostConfig']
    observation=dict(container_id=item['Id'],running=state['Running'],exit_code=state['ExitCode'],
        oom_killed=state['OOMKilled'],restart=host['RestartPolicy']['Name'],image=item['Image'],
        cpu_nanos=host['NanoCpus'],memory=host['Memory'],memory_swap=host['MemorySwap'],pids=host['PidsLimit'],
        user=config['User'],readonly_rootfs=host['ReadonlyRootfs'],cap_drop=host['CapDrop'],
        security_opt=host['SecurityOpt'],entrypoint=config['Entrypoint'],cmd_sha256=hashlib.sha256(encoded(config['Cmd'])).hexdigest())
    last_guard=0.0
    def guard(force=False):
        nonlocal last_guard
        if not force and time.monotonic()-last_guard<1.0:return
        if (sha('/srv/primus/historical-market-data/storage/_primus_metadata/release_manifest.json')!=
                '185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a'
            or sha('/etc/primus-hmd-volume/policy.json')!=
                '40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'):
            raise RuntimeError('read-only recovery authority drift')
        last_guard=time.monotonic()
    result=review(root,observation,now=time.time(),
        clock_domain=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),guard=guard)
    guard(force=True)
    result['observation_sha256']=hashlib.sha256(encoded(observation)).hexdigest()
    result['plan_sha256']=hashlib.sha256(encoded(result)).hexdigest()
    if args.summary:
        result={**{k:v for k,v in result.items() if k not in {'reusable_candidates','reviewed_overlaps','original_receipt_pins'}},
            'reusable_files':len(result['reusable_candidates']),
            'reusable_rows':sum(r['rows'] for r in result['reusable_candidates']),
            'reusable_parts':sum(r['parts'] for r in result['reusable_candidates']),
            'reviewed_rest_overlaps':len(result['reviewed_overlaps'])}
    print(json.dumps(result,sort_keys=True,indent=2))


if __name__=='__main__':main()
