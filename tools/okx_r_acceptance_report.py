"""Pure report composition: a fresh integrity check is not installed acceptance."""
import math

IDENTITY = ('verified_parts', 'hashed_bytes', 'footer_rows', 'row_groups',
            'plan_sha256', 'wheel_sha256')


def one_use_deadline(started_at):
    """Owner-approved900s window; call ONCE, never from a polling guard."""
    if type(started_at) not in (int, float) or not math.isfinite(started_at) or started_at < 0:
        raise ValueError('finite execution start required')
    return started_at + 900


def merge_verified_acceptance(installed, fresh):
    """Preserve the installed-suite verdict; replace only reverified stat pins.

    Neither status may stand in for the other. The caller still verifies the
    immutable receipt hashes, current part stats and full publisher gates.
    """
    if not (installed.get('status') == 'R_INSTALLED_SHADOW_ACCEPTANCE_PASS'
            and installed.get('installed_reader_verified') is True
            and installed.get('legacy_tests_passed') is True
            and installed.get('tests') == 85 and installed.get('skipped') == 0
            and installed.get('verified_parts') == 60):
        raise ValueError('actual installed acceptance required')
    if fresh.get('status') != 'EXACT60_HASH_FOOTER_SCHEMA_PASS':
        raise ValueError('fresh full integrity acceptance required')
    if any(key not in installed or key not in fresh or installed[key] != fresh[key] for key in IDENTITY):
        raise ValueError('installed/fresh payload identity drift')
    stats = fresh.get('part_stats')
    if not isinstance(stats, dict) or len(stats) != 60 or any(
            not isinstance(v, list) or len(v) != 5 or any(type(n) is not int for n in v)
            for v in stats.values()):
        raise ValueError('all60 fresh stat signatures required')
    result = dict(installed)
    result['part_stats'] = stats
    result['fresh_integrity_status'] = fresh['status']
    return result
