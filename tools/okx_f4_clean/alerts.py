"""Heartbeat writer and Discord operational alerts for clean F4."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

try:
    from collectors.b0_discord_monitor import load_discord_webhook_url, send_discord_message
except ModuleNotFoundError:
    _DISCORD_ALLOWED_HOSTS = {'discord.com', 'discordapp.com'}

    def load_discord_webhook_url(path: Path | None = None) -> str:
        secret_path = path or Path(os.getenv('DISCORD_WEBHOOK_URL_FILE', '').strip() or '/run/secrets/primus_hmd_discord_webhook')
        value = secret_path.read_text(encoding='utf-8').strip()
        parsed = urlsplit(value)
        if (
            parsed.scheme != 'https'
            or parsed.hostname not in _DISCORD_ALLOWED_HOSTS
            or parsed.port is not None
            or not parsed.path.startswith('/api/webhooks/')
            or not parsed.path[len('/api/webhooks/'):].strip('/')
        ):
            raise RuntimeError('Discord webhook secret is not an allowed HTTPS Discord webhook URL')
        return value

    def send_discord_message(webhook_url: str, content: str, *, timeout_seconds: float = 10.0) -> None:
        payload = json.dumps({'content': str(content)[:1900], 'allowed_mentions': {'parse': []}}).encode('utf-8')
        request = Request(
            webhook_url,
            data=payload,
            headers={'Content-Type': 'application/json', 'User-Agent': 'primus-hmd-b0-monitor/1'},
            method='POST',
        )
        try:
            with urlopen(request, timeout=timeout_seconds) as response:
                if not 200 <= int(response.status) < 300:
                    raise RuntimeError('Discord webhook returned a non-success status')
        except (HTTPError, URLError, TimeoutError, OSError) as exc:
            raise RuntimeError('Discord webhook delivery failed') from exc
from collectors.okx.venue_journal import encoded
from tools.okx_f4_clean.state import (
    ACTIVATION,
    CANARY_SOURCE_PIN,
    DISCORD_SECRET_PATH,
    HEARTBEAT_PATH,
    SCOPE,
    STATE_ROOT,
    atomic_write_json,
)
from tools.okx_overnight import f_finish_f4_operations as ops


def write_heartbeat(
    *,
    mode: str,
    phase: str,
    cycle: str,
    manifest_sha256: str,
    observed_ms: int | None = None,
    last_progress_ms: int | None = None,
    requests: int = 0,
    response_bytes: int = 0,
    pending_rows: int = 0,
    paused_series: int = 0,
    heartbeat_path: Path = HEARTBEAT_PATH,
    extra: dict | None = None,
) -> dict:
    now_ms = int(time.time() * 1000) if observed_ms is None else observed_ms
    prog_ms = now_ms if last_progress_ms is None else min(last_progress_ms, now_ms)
    doc = ops.heartbeat(
        activation=ACTIVATION,
        scope=SCOPE,
        source_sha256=CANARY_SOURCE_PIN,
        cycle=cycle,
        mode=mode,
        phase=phase,
        manifest_sha256=manifest_sha256,
        observed_ms=now_ms,
        last_progress_ms=prog_ms,
        requests=requests,
        response_bytes=response_bytes,
        pending_rows=pending_rows,
        paused_series=paused_series,
    )
    if extra:
        # Keep the strict ops schema file separate if needed; store extra operational context cleanly.
        atomic_write_json(heartbeat_path.with_name('heartbeat_detail.json'), dict(doc, **extra))
    atomic_write_json(heartbeat_path, doc)
    return doc


def send_alert(
    beat: dict,
    *,
    reason: str,
    detail: str = '',
    secret_path: Path = DISCORD_SECRET_PATH,
    receipt_dir: Path | None = None,
) -> dict:
    """Send a secret-free alert via Discord webhook using existing b0_discord_monitor."""
    payload = ops.discord_payload(beat, reason=reason)
    content = payload['content']
    if detail:
        content = f"{content}; {detail}"[:1900]
    url = load_discord_webhook_url(secret_path)
    send_discord_message(url, content)
    receipt = dict(
        schema=ops.DELIVERY_SCHEMA,
        status='DELIVERED',
        provider='discord-webhook',
        reason=reason,
        heartbeat_sha256=hashlib.sha256(encoded(beat)).hexdigest(),
        source_sha256=beat['source_sha256'],
        cycle=beat['cycle'],
        payload_sha256=hashlib.sha256(encoded(payload)).hexdigest(),
        delivered_at_ms=int(time.time() * 1000),
    )
    out_dir = (STATE_ROOT / 'alerts') if receipt_dir is None else receipt_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(out_dir / f"alert-{reason.lower()}-{receipt['delivered_at_ms']}.json", receipt)
    return receipt
