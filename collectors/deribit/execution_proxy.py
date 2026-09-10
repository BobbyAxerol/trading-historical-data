"""Writer-side import surface for the Phase 8 Deribit execution proxy.

The implementation lives in :mod:`loaders.deribit_execution_proxy` so the
read-only consumer wheel and the collector side share one deterministic,
future-safe calibration contract.  This module intentionally performs no API
call, Parquet write, or background fit by itself.
"""

from loaders.deribit_execution_proxy import (
    DAY_MS,
    EXECUTION_PROXY_VERSION,
    PROXY_COLUMNS,
    DeribitExecutionProxy,
    ExecutionProxyConfig,
    ExecutionProxyError,
    ExecutionProxyFit,
    ProxyStatistic,
)


__all__ = [
    "DAY_MS",
    "EXECUTION_PROXY_VERSION",
    "PROXY_COLUMNS",
    "DeribitExecutionProxy",
    "ExecutionProxyConfig",
    "ExecutionProxyError",
    "ExecutionProxyFit",
    "ProxyStatistic",
]
