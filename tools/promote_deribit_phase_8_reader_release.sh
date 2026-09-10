#!/usr/bin/env bash
# Atomically publish the owner-approved Phase 8 Deribit QuantBT reader surface.
#
# This is deliberately offline-only: it audits already-existing Phase 7 parts
# and the instrument dimension, updates the release manifest/evidence, and
# never calls Deribit, starts Compose, or writes market-data Parquet.
set -euo pipefail

readonly APPROVAL_VARIABLE="PRIMUS_HMD_PHASE_8_DERIBIT_READER_RELEASE_APPROVED"
readonly EXPECTED_APPROVAL="approved"
readonly RELEASE_TAG="primus-historical-market-data-deribit-quantbt-v1.0.0rc1"
readonly READER_VERSION="0.1.0rc5"
readonly SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
readonly REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd -P)"
readonly RUNTIME_ROOT="/srv/primus/historical-market-data"
readonly READER_PYTHON="/home/bobby/pool_alpha/.venv-hmd-reader/bin/python"
readonly WHEEL_PATH="${RUNTIME_ROOT}/releases/reader/primus_historical_market_data-${READER_VERSION}-py3-none-any.whl"

die() {
    printf 'promote_deribit_phase_8_reader_release: %s\n' "$*" >&2
    exit 2
}

[[ "$#" -eq 0 ]] || die "this exact Phase 8 release runner accepts no arguments"
[[ "${!APPROVAL_VARIABLE:-}" == "${EXPECTED_APPROVAL}" ]] || die "set ${APPROVAL_VARIABLE}=approved after owner approval"
[[ -x "${READER_PYTHON}" ]] || die "shared approved reader Python is missing: ${READER_PYTHON}"
[[ -r "${WHEEL_PATH}" ]] || die "approved rc5 reader wheel is missing: ${WHEEL_PATH}"
[[ -d "${RUNTIME_ROOT}/storage" ]] || die "dedicated runtime storage root is missing: ${RUNTIME_ROOT}/storage"

readonly COMMIT="$(git -C "${REPO_ROOT}" rev-parse HEAD)"
readonly TAG_COMMIT="$(git -C "${REPO_ROOT}" rev-list -n1 "${RELEASE_TAG}" 2>/dev/null || true)"
[[ "${TAG_COMMIT}" == "${COMMIT}" ]] || die "${RELEASE_TAG} must exist locally and point exactly to HEAD ${COMMIT}"

cd "${REPO_ROOT}"
exec "${READER_PYTHON}" -m collectors.deribit_phase_8_release \
    --runtime-root "${RUNTIME_ROOT}" \
    promote \
    --git-commit "${COMMIT}" \
    --git-tag "${RELEASE_TAG}" \
    --wheel "${WHEEL_PATH}"
