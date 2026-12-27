"""Six bounded catalog checks using the unused B3 budget, not a reset."""
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal

from .b3 import BASE, GROUPS, PACKET, process_limits, validate_inventory_result
from .catalog import CATALOG_PATH, QualificationError, bucket_ms, decode_catalog, strict_json
from .client import PublicMetadataClient, RequestBudget
from .qualification import REPO, atomic_evidence, encoded, health_and_headroom, require_unused_capture


def requests():
    definitions = [("SPOT","ETH-USDT,BETH-ETH","2025-02-28","2025-02-28"),
                   ("OPTION","ETH-USD","2025-01-19","2025-01-20")]
    definitions += [(kind,scope,"2026-11-04","2026-11-04") for kind,scope in GROUPS]
    return [{"path":CATALOG_PATH,"canary":False,"params":{
        "module":"4","instType":kind,"dateAggrType":"daily","begin":bucket_ms(start,"4"),"end":bucket_ms(end,"4"),
        "instIdList" if kind=="SPOT" else "instFamilyList":scope}} for kind,scope,start,end in definitions]


def run():
    if os.environ.get("PRIMUS_HMD_OKX_H02_B3_APPROVED")!="approved":
        raise QualificationError("B3 approval required")
    paths=list(BASE.glob("b3-metadata-*/report.json"))
    if len(paths)!=1:raise QualificationError("expected one B3 metadata report")
    prior=strict_json(paths[0].read_bytes())
    remaining=320-prior["http_attempts"]
    if remaining<6:raise QualificationError("insufficient remaining B3 budget")
    health=strict_json((REPO/"configs/okx_h02_metadata.packet.json").read_bytes())
    health_and_headroom(health)
    lockfd=os.open(BASE/"metadata.lock",os.O_RDWR|os.O_NOFOLLOW)
    with os.fdopen(lockfd,"r+") as lock:
        fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        require_unused_capture(BASE,"b3-confirm")
        folder=BASE/datetime.now(timezone.utc).strftime("b3-confirm-%Y%m%dT%H%M%S%fZ");folder.mkdir(mode=0o750)
        plan=requests()
        atomic_evidence(folder/"review.json",encoded({"requests":plan,"prior_report":str(paths[0]),"prior_sha256":hashlib.sha256(paths[0].read_bytes()).hexdigest(),
            "remaining_attempts":remaining,"source_sha256":{str(p.relative_to(REPO)):hashlib.sha256(p.read_bytes()).hexdigest() for p in
                [Path(__file__),REPO/"collectors/okx/client.py",REPO/"collectors/okx/b3.py",PACKET]}}))
        def recorder(event,raw):
            if raw is not None:atomic_evidence(folder/"responses"/(hashlib.sha256(raw).hexdigest()+".json"),raw)
            atomic_evidence(folder/f"attempt-{event['attempt']:02}.json",encoded(event))
        client=PublicMetadataClient(budget=RequestBudget(attempts_max=remaining,total_bytes_max=64*1024**2-prior["response_bytes_including_error_bodies"]),recorder=recorder)
        results=[];terminal=None;process_limits(600)
        try:
            for item in plan:
                health_and_headroom(health)
                decoded=decode_catalog(client.get(item["path"],item["params"]),item["params"])
                validate_inventory_result(decoded,item)
                result={"request":item,**decoded};results.append(result)
                atomic_evidence(folder/f"result-{len(results):02}.json",encoded(result))
        except (OSError,ValueError) as exc:terminal=type(exc).__name__+": "+str(exc)
        finally:signal.alarm(0)
        report={"results":results,"http_attempts":client.budget.attempts,
                "b3_metadata_attempts_total":prior["http_attempts"]+client.budget.attempts,
                "response_bytes":client.budget.received_bytes,"terminal_stop":terminal,
                "status":"CAPTURED_NOT_CONFIRMED_EMPTY_MARKET_DATA" if len(results)==6 else "INCOMPLETE"}
        atomic_evidence(folder/"report.json",encoded(report))
        print(json.dumps({"evidence":str(folder/"report.json"),"attempts":client.budget.attempts,"listed_files":[len(r["files"]) for r in results],"terminal_stop":terminal}))


if __name__=="__main__":run()
