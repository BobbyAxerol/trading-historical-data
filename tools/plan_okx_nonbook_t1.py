"""Read-only T1 plan; no run mode, GET, runtime writes or URL disclosure."""
import json
from pathlib import Path
import sys


def main():
    repo = Path("/srv/primus/src/historical-market-data")
    root = Path("/srv/primus/historical-market-data/state/okx_historical/phase_h06_supplement/20261112-S1-v1")
    sys.path.insert(0, str(repo))
    from collectors.okx.numeric_archive import sha
    from collectors.okx.nonbook_archive_plan import plan_nonbook_archives
    if sha(root / "result.json") != "8cc9e9a142d66944ab80d3289a285991a8ade162d0ff12b4dc50cded00a3aec6":
        raise RuntimeError("S1 terminal result pin differs")
    documents = []
    for path in sorted(root.glob("catalog-*.json")):
        if path.stat().st_size > 2*1024**2:
            raise RuntimeError("bounded catalog required")
        documents.append(json.loads(path.read_bytes()))
    result = plan_nonbook_archives(documents)
    files = result.pop("files")
    result["catalog_files_sha256"] = {path.name:sha(path) for path in sorted(root.glob("catalog-*.json"))}
    result["exact_file_inventory_sha256"] = __import__("hashlib").sha256(
        json.dumps(files, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    result["network_requests"] = result["runtime_writes"] = 0
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
