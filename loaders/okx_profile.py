"""Versioned native-book policy accepted by the owner, not venue certification.

This module describes the rule. Only SHA-pinned canonical evidence can accept
an instance of it; constructing this dictionary does not release any data.
"""
from __future__ import annotations

PROFILE_ID = 'okx_archive_l400_absolute_v1'
ACCEPTANCE_BASIS = 'OWNER_ACCEPTED_DOCUMENTED_RULES_WITH_EMPIRICAL_ARCHIVE_MAPPING'
UNITS = {'BETH-ETH': 'BETH', 'ETH-USDT': 'ETH',
         'ETH-USD-SWAP': 'CONTRACTS', 'ETH-USDT-SWAP': 'CONTRACTS'}


def profile_body(instrument):
    if instrument not in UNITS:
        raise ValueError('instrument is outside the accepted CORE30 profile')
    return dict(profile_id=PROFILE_ID, profile_version=1, status='REPLAY_QUALIFIED',
        qualification_scope='NATIVE_PRICE_LEVEL_REPLAY', acceptance_basis=ACCEPTANCE_BASIS,
        producer_certified=False, module=4, source_depth=400,
        snapshot_complete=True, snapshot_completeness_scope='DECLARED_SOURCE_DEPTH_ONLY',
        quantity_semantics='ABSOLUTE_DELETE_ZERO', empty_update_semantics='UNCHANGED',
        ordering='PHYSICAL_ARCHIVE_CURSOR', source_time_semantics='ARCHIVE_PUSH_TIME',
        native_quantity_unit=UNITS[instrument],
        native_unit_basis='OKX_PRODUCT_UNIT_RULE_APPLIED_BY_ACCEPTED_ARCHIVE_PROFILE',
        economic_conversion=False, historical_contract_factors='NOT_APPLIED',
        continuity='UNVERIFIABLE_NO_SEQUENCE', queue_observability=False)


def validate_profile(profile, instrument):
    """Reject changed rules/units instead of letting metadata upgrade guarantees."""
    expected = profile_body(instrument)
    if not isinstance(profile, dict) or any(type(profile.get(k)) is not type(v) or profile.get(k) != v for k, v in expected.items()):
        raise ValueError('archive profile rule, unit or capability differs from accepted native-book policy')
    if set(profile) != set(expected) | {'evidence_sha256'}:
        raise ValueError('archive profile has unknown policy fields')
    return profile
