"""Read-only host preflight, not commissioning or recovery authority.

Check the CURRENT process before importing the frozen commissioning source.
A successful child-process import does not qualify its parent's interpreter.
Do not resolve sys.executable to its shared base binary: venv identity matters.
This module changes no environment, ledger, proof, source ZIP or service.
"""
import argparse
from decimal import Decimal
import importlib
import io
import json
from pathlib import Path
import sys

PREFIX = Path('/home/bobby/pool_alpha/.venv-hmd-reader')
PYTHON = str(PREFIX/'bin/python')
VERSION = (3, 12, 13)
VERSIONS = {'pyarrow': '24.0.0', 'pandas': '2.3.3', 'duckdb': '1.5.5'}
SITE = PREFIX/'lib/python3.12/site-packages'


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def identity(executable, prefix, version):
    require(executable == PYTHON, 'F4_HOST_EXACT_CURRENT_INTERPRETER')
    require(prefix == str(PREFIX), 'F4_HOST_EXACT_VENV_PREFIX')
    require(tuple(version[:3]) == VERSION, 'F4_HOST_QUALIFIED_PYTHON_VERSION')


def dependency(name, version, origin):
    require(name in VERSIONS and version == VERSIONS[name],
            'F4_HOST_QUALIFIED_DEPENDENCY_VERSION')
    require(type(origin) is str and bool(origin), 'F4_HOST_DEPENDENCY_ORIGIN_REQUIRED')
    path = Path(origin).resolve()
    require(path.is_relative_to(SITE.resolve()), 'F4_HOST_DEPENDENCY_IN_READER_VENV')
    return {'version': version, 'origin': str(path)}


def codecs(pa, pq, pd, duckdb):
    """Tiny in-memory round trip; one DuckDB thread, no disk spill/network."""
    require(pa.Codec.is_available('zstd'), 'F4_HOST_PARQUET_ZSTD_AVAILABLE')
    value = Decimal('0.10000000')
    table = pa.table({'value': pa.array([value], type=pa.decimal128(18, 8))})
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression='zstd')
    buffer.seek(0)
    actual = pq.read_table(buffer, use_threads=False)
    require(actual.schema == table.schema and actual.to_pylist() == table.to_pylist(),
            'F4_HOST_EXACT_PARQUET_DECIMAL_ROUNDTRIP')
    require(pd.DataFrame({'value': [value]}).iloc[0, 0] == value,
            'F4_HOST_PANDAS_DECIMAL')
    conn = duckdb.connect(':memory:', config={'threads': '1', 'memory_limit': '128MB',
        'max_temp_directory_size': '0B', 'enable_external_access': 'false'})
    try:
        row = conn.execute("SELECT CAST('0.10000000' AS DECIMAL(18,8))").fetchone()
        require(row == (value,), 'F4_HOST_DUCKDB_DECIMAL')
    finally:
        conn.close()


def check_runtime():
    # Deliberately BEFORE any third-party import or commissioning action.
    identity(sys.executable, sys.prefix, sys.version_info)
    modules, facts = {}, {}
    for name in VERSIONS:
        module = importlib.import_module(name)
        facts[name] = dependency(name, module.__version__, getattr(module, '__file__', None))
        modules[name] = module
    pq = importlib.import_module('pyarrow.parquet')
    dependency('pyarrow', modules['pyarrow'].__version__, getattr(pq, '__file__', None))
    codecs(modules['pyarrow'], pq, modules['pandas'], modules['duckdb'])
    return dict(status='HOST_RUNTIME_PASS_NOT_ADMISSION', executable=sys.executable,
        prefix=sys.prefix, version=list(sys.version_info[:3]), dependencies=facts,
        in_memory_decimal_parquet_duckdb=True, provider_requests=0,
        ledger_writes=0, market_starts=0, manifest_changed=False,
        recovery_authorized=False, updater_commissioned=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', required=True, action='store_true')
    parser.parse_args()
    try:
        result = check_runtime()
    except Exception as exc:
        print(json.dumps(dict(status='HOST_RUNTIME_REFUSED_BEFORE_ADMISSION',
            error_type=type(exc).__name__, reason=str(exc)), sort_keys=True))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
