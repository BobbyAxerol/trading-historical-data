"""Finite H02 archive evidence capture. No canonical writer or extraction."""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sys
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener

from .catalog import QualificationError, safe_download_url, strict_json
from .client import BudgetExceeded, NoRedirect
from .qualification import REPO, RUNTIME, atomic_evidence, encoded, health_and_headroom, require_unused_capture

PACKET = REPO / "configs/okx_h02_samples.packet.json"


def validate_samples(packet: dict) -> None:
    samples=packet.get("samples")
    if packet.get("packet_id") != "okx_h02_b2_six_book_samples_v1" or not isinstance(samples,list) or len(samples)!=6:
        raise QualificationError("expected six pinned source samples")
    if packet.get("max_compressed_bytes") != 512*1024**2 or packet.get("http_attempts_max") != 12:
        raise QualificationError("sample budget changed")
    names=set()
    for item in samples:
        if item["filename"] in names or item["inst_type"] not in {"SPOT","SWAP","FUTURES","OPTION"}:
            raise QualificationError("duplicate/unknown sample")
        names.add(item["filename"])
        url=safe_download_url(item["url"])
        if url!=item["url"] or urlsplit(url).path.rsplit("/",1)[-1] != item["filename"]:
            raise QualificationError("sample URL must match unsigned captured catalog locator")
        if item["day"] not in {"2025-01-02","2026-11-01"}:
            raise QualificationError("outside reviewed sample days")
        source=Path(item["catalog_response"])
        if not source.is_relative_to(RUNTIME/"state/okx_historical/phase_h02"):
            raise QualificationError("catalog evidence outside H02")
        raw=source.read_bytes()
        if hashlib.sha256(raw).hexdigest()!=item["catalog_response_sha256"]:
            raise QualificationError("catalog evidence hash changed")
        listed=[f for outer in strict_json(raw)["data"] for group in outer.get("details",[]) for f in group.get("groupDetails",[])]
        if not any(f.get("filename")==item["filename"] and f.get("url")==item["url"] for f in listed):
            raise QualificationError("sample was not actually listed")


def download_one(item: dict, target: Path, remaining: int, *, opener=None, progress=lambda n: None) -> dict:
    """Count every received byte; reject unknown/oversized length before body."""
    opener=opener or build_opener(ProxyHandler({}),NoRedirect())
    req=Request(item["url"],headers={"Accept-Encoding":"identity","User-Agent":"primus-hmd-h02-sample/1"},method="GET")
    part=target.with_suffix(".partial")
    h=hashlib.sha256();written=0
    with opener.open(req,timeout=10) as response:
        length=response.headers.get("Content-Length")
        if response.status!=200 or length is None or not length.isdecimal() or not 0<int(length)<=remaining:
            raise BudgetExceeded("unknown/oversized sample Content-Length or non-200; body not read")
        expected=int(length)
        if response.headers.get("Content-Encoding", "identity") not in {"identity", ""}:
            raise QualificationError("unexpected HTTP content encoding")
        with part.open("xb") as handle:
            os.fchmod(handle.fileno(),0o640)
            while True:
                block=response.read(min(256*1024,expected-written+1))
                if not block:
                    break
                written+=len(block);progress(len(block))
                if written>expected or written>remaining:
                    raise BudgetExceeded("actual compressed body byte cap")
                handle.write(block);h.update(block)
            if written!=expected:
                raise QualificationError("truncated sample; partial retained, not accepted")
            handle.flush();os.fsync(handle.fileno())
    raw_hash=h.hexdigest();final=target.parent/(raw_hash+".tar.gz")
    if final.exists():
        raise QualificationError("raw content already present; preserve partial, no duplicate publish")
    os.replace(part,final)
    fd=os.open(final.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)
    return {**item,"raw_path":str(final),"raw_sha256":raw_hash,"compressed_bytes":written,
            "status":"DOWNLOADED_NOT_SOURCE_QUALIFIED"}


def capture(packet: dict) -> dict:
    if os.environ.get("PRIMUS_HMD_OKX_H02_SAMPLES_APPROVED")!="approved":
        raise QualificationError("H02 sample approval required")
    validate_samples(packet)
    digest=hashlib.sha256(PACKET.read_bytes()).hexdigest()
    if os.environ.get("PRIMUS_HMD_OKX_H02_SAMPLES_SHA256")!=digest:
        raise QualificationError("sample packet identity mismatch")
    metadata_packet=strict_json((REPO/"configs/okx_h02_metadata.packet.json").read_bytes())
    health_and_headroom(metadata_packet)
    base=RUNTIME/"state/okx_historical/phase_h02"
    lockfd=os.open(base/"metadata.lock",os.O_RDWR|os.O_NOFOLLOW)
    with os.fdopen(lockfd,"r+") as lock:
        fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        require_unused_capture(base,"samples")
        folder=base/datetime.now(timezone.utc).strftime("samples-%Y%m%dT%H%M%S%fZ")
        folder.mkdir(mode=0o750);raw_dir=folder/"raw";raw_dir.mkdir(mode=0o750)
        resource.setrlimit(resource.RLIMIT_AS,(4*1024**3,4*1024**3))
        resource.setrlimit(resource.RLIMIT_CPU,(120,120))
        resource.setrlimit(resource.RLIMIT_NOFILE,(128,128))
        os.sched_setaffinity(0,set(sorted(os.sched_getaffinity(0))[:2]))
        def deadline(signum,frame):raise BudgetExceeded("1800-second sample deadline")
        signal.signal(signal.SIGALRM,deadline);signal.alarm(1800)
        results=[];received=0;attempts=0;terminal=None
        def progress(n):
            nonlocal received
            received+=n
            if received>packet["max_compressed_bytes"]:raise BudgetExceeded("aggregate download bytes")
        try:
            for item in packet["samples"]:
                health_and_headroom(metadata_packet)
                if attempts>=packet["http_attempts_max"]:raise BudgetExceeded("download attempt cap")
                attempts+=1
                result=download_one(item,raw_dir/f"sample-{attempts:02}",packet["max_compressed_bytes"]-received,progress=progress)
                results.append(result);atomic_evidence(folder/f"result-{attempts:02}.json",encoded(result))
                print(json.dumps({"sample":item["filename"],"bytes":result["compressed_bytes"],"sha256":result["raw_sha256"]}),flush=True)
                time.sleep(1)
        except (OSError,ValueError) as exc:
            terminal=type(exc).__name__+": "+str(exc)
        finally:signal.alarm(0)
        report={"packet":packet,"packet_sha256":digest,
                "source_sha256":{str(p.relative_to(REPO)):hashlib.sha256(p.read_bytes()).hexdigest()
                                 for p in [Path(__file__),REPO/"collectors/okx/catalog.py",REPO/"collectors/okx/qualification.py"]},
                "results":results,"http_attempts":attempts,
                "received_bytes":received,"terminal_stop":terminal,"source_qualified":False,
                "status":"CAPTURED_NOT_QUALIFIED" if len(results)==6 else "INCOMPLETE"}
        atomic_evidence(folder/"report.json",encoded(report))
        return {"status":report["status"],"evidence":str(folder/"report.json"),"files":len(results),"bytes":received}


def main(argv=None):
    args=sys.argv[1:] if argv is None else argv
    try:
        packet=strict_json(PACKET.read_bytes());validate_samples(packet)
        if args==["check"]:result={"status":"OFFLINE_SAMPLE_PACKET_VALID","files":6,"sha256":hashlib.sha256(PACKET.read_bytes()).hexdigest()}
        elif args==["run"]:result=capture(packet)
        else:raise QualificationError("usage: python -m collectors.okx.sampling check|run")
        print(json.dumps(result,indent=2));return 2 if result.get("status")=="INCOMPLETE" else 0
    except (OSError,ValueError,KeyError,TypeError) as exc:
        print(json.dumps({"status":"BLOCKED","error":str(exc)}));return 64


if __name__=="__main__":raise SystemExit(main())
