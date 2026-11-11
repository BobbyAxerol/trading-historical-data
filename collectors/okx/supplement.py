"""H02 remaining metadata budget: monthly inventory/current unit fixtures."""
from __future__ import annotations
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sys
from datetime import datetime,timezone
from .catalog import CATALOG_PATH,QualificationError,bucket_ms,decode_catalog,strict_json
from .client import BudgetExceeded,PublicMetadataClient,RequestBudget
from .qualification import REPO,RUNTIME,atomic_evidence,encoded,health_and_headroom,require_unused_capture

PRIOR=RUNTIME/"state/okx_historical/phase_h02/run-20261105T132940395041Z/report.json"


def requests_for(prior):
    requests=[]
    for start,end in [("2025-01-01","2025-10-01"),("2025-11-01","2026-08-01"),("2026-09-01","2026-11-01")]:
        for kind,scope in [("SPOT","ETH-USDT,BETH-ETH"),("SWAP","ETH-USDT,ETH-USD"),("FUTURES","ETH-USD"),("OPTION","ETH-USD")]:
            params={"module":"4","instType":kind,"instIdList" if kind=="SPOT" else "instFamilyList":scope,
                    "dateAggrType":"monthly","begin":bucket_ms(start,"4"),"end":bucket_ms(end,"4")}
            requests.append({"name":f"inventory-{kind}-{start}-{end}","path":CATALOG_PATH,"params":params})
    option=next(r for r in prior["results"] if r["name"]=="registry-OPTION")["instruments"][0]["raw_metadata"]["instId"]
    for size in ["1","10"]:
        requests.append({"name":"convert-option-"+size,"path":"/api/v5/public/convert-contract-coin","params":{"instId":option,"type":"2","sz":size}})
    requests.extend([{"name":"option-tick-bands","path":"/api/v5/public/instrument-tick-bands","params":{"instType":"OPTION","instFamily":"ETH-USD"}},
                     {"name":"option-exercise-history","path":"/api/v5/public/delivery-exercise-history","params":{"instType":"OPTION","instFamily":"ETH-USD","limit":"100"}}])
    return requests


def run():
    if os.environ.get("PRIMUS_HMD_OKX_H02_SUPPLEMENT_APPROVED")!="approved":raise QualificationError("full H02 approval required")
    prior=strict_json(PRIOR.read_bytes());remaining=40-prior["http_attempts"]
    if remaining<=0:raise BudgetExceeded("cumulative H02 metadata attempt cap")
    packet=strict_json((REPO/"configs/okx_h02_metadata.packet.json").read_bytes());health_and_headroom(packet)
    base=RUNTIME/"state/okx_historical/phase_h02";lockfd=os.open(base/"metadata.lock",os.O_RDWR|os.O_NOFOLLOW)
    with os.fdopen(lockfd,"r+") as lock:
        fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        require_unused_capture(base,"supplement")
        folder=base/datetime.now(timezone.utc).strftime("supplement-%Y%m%dT%H%M%S%fZ");folder.mkdir(mode=0o750)
        plan=requests_for(prior)
        atomic_evidence(folder/"request_packet.json",encoded({"prior":str(PRIOR),"remaining_attempts":remaining,"requests":plan}))
        resource.setrlimit(resource.RLIMIT_AS,(4*1024**3,4*1024**3));resource.setrlimit(resource.RLIMIT_CPU,(120,120))
        resource.setrlimit(resource.RLIMIT_NOFILE,(128,128))
        os.sched_setaffinity(0,set(sorted(os.sched_getaffinity(0))[:2]))
        def stop(signum,frame):raise BudgetExceeded("supplement 600s deadline")
        signal.signal(signal.SIGALRM,stop);signal.alarm(600)
        def recorder(event,raw):
            if raw is not None:atomic_evidence(folder/"responses"/(hashlib.sha256(raw).hexdigest()+".json"),raw)
            atomic_evidence(folder/f"attempt-{event['attempt']:02}.json",encoded(event))
        client=PublicMetadataClient(budget=RequestBudget(attempts_max=remaining,total_bytes_max=64*1024**2-prior["response_bytes"]),recorder=recorder)
        results=[];terminal=None
        try:
            for item in plan:
                health_and_headroom(packet);result={"name":item["name"],"request":item}
                try:
                    data=client.get(item["path"],item["params"])
                    if item["path"]==CATALOG_PATH:result.update(decode_catalog(data,item["params"]))
                    else:result.update(status="CAPTURED_CURRENT_NOT_HISTORICAL_SCALE_PROOF",data=data)
                except BudgetExceeded:raise
                except QualificationError as exc:result.update(status="ERROR_OR_QUARANTINED",error=str(exc))
                results.append(result);atomic_evidence(folder/f"result-{len(results):02}.json",encoded(result))
        except (OSError,ValueError) as exc:terminal=str(exc)
        finally:signal.alarm(0)
        report={"results":results,"http_attempts":client.budget.attempts,"cumulative_metadata_attempts":prior["http_attempts"]+client.budget.attempts,
                "response_bytes":client.budget.received_bytes,"terminal_stop":terminal,"source_qualified":False,
                "source_sha256":{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in [Path(__file__),REPO/"collectors/okx/client.py",REPO/"collectors/okx/catalog.py"]}}
        atomic_evidence(folder/"report.json",encoded(report))
        print(json.dumps({"evidence":str(folder/"report.json"),"completed_requests":len(results),"cumulative_metadata_attempts":report["cumulative_metadata_attempts"],"terminal_stop":terminal},indent=2))


if __name__=="__main__":
    try:run()
    except (OSError,ValueError,KeyError,TypeError) as exc:
        print(json.dumps({"status":"BLOCKED","error":str(exc)}));raise SystemExit(64)
