"""Durable bounded cycle retries; failed provider work never becomes healthy sleep."""
from __future__ import annotations

from datetime import datetime, timezone
import math
from zoneinfo import ZoneInfo

MAX_ATTEMPTS = 3  # initial cycle + two retries; each provider retry stays rate-limited
RETRY_SECONDS = (300, 900, 86400)
ZONE = ZoneInfo("Asia/Ho_Chi_Minh")


def validate_frame(frame, symbol: str, start: str, end: str) -> None:
    """Reject unusable source data BEFORE append; never invent or reprice bars."""
    import pandas as pd
    required = {"time", "symbol", "open", "high", "low", "close", "volume", "source", "ingested_at"}
    if frame.empty or not required <= set(frame.columns):
        raise ValueError("daily response is empty or missing canonical columns")
    times = pd.to_datetime(frame["time"], errors="coerce")
    numeric = frame[["open", "high", "low", "close", "volume"]]
    if (times.isna().any() or times.duplicated().any() or
            not times.between(pd.Timestamp(start), pd.Timestamp(end)).all() or
            not frame["symbol"].eq(symbol).all() or
            not frame["source"].isin(("vnstock_vci", "vnstock_kbs")).all()):
        raise ValueError("daily source identity/time validation failed")
    if not all(type(value) is not bool and math.isfinite(float(value)) and float(value) >= 0
               for value in numeric.to_numpy().flat):
        raise ValueError("daily source numeric validation failed")
    if ((frame["high"] < numeric[["open", "close", "low"]].max(axis=1)).any() or
            (frame["low"] > numeric[["open", "close", "high"]].min(axis=1)).any()):
        raise ValueError("daily source OHLC validation failed")


def _clock(now: datetime | None) -> datetime:
    value = now or datetime.now(ZONE)
    if value.tzinfo is None:
        raise ValueError("daily schedule requires an aware clock")
    return value.astimezone(ZONE)


def recover_legacy_failure(schedule: dict, heartbeat: dict, *, now: datetime | None = None) -> dict:
    """Migrate only the known old false-success schedule; preserve one consumed cycle."""
    current = _clock(now)
    day = current.date().isoformat()
    result = dict(schedule)
    if result.get("cycle_status") or result.get("last_run_date") != day or heartbeat.get("status") != "error":
        return result
    try:
        failed_at = datetime.fromisoformat(heartbeat["updated_at"])
        if failed_at.tzinfo is None or failed_at.astimezone(ZONE).date() != current.date():
            return result
    except (KeyError, TypeError, ValueError):
        return result
    result.update(cycle_status="error", attempt_date=day, cycle_attempts=1,
                  next_retry_epoch=failed_at.timestamp() + RETRY_SECONDS[0],
                  legacy_failed_cycle_retained=True)
    # Keep last_run_date as evidence. cycle_status, not that old field, controls retry.
    return result


def due(schedule_hhmm: str, schedule: dict, *, now: datetime | None = None) -> bool:
    current = _clock(now)
    hour, minute = map(int, schedule_hhmm.split(":"))
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError("invalid daily schedule")
    if (current.hour, current.minute) < (hour, minute):
        return False
    day = current.date().isoformat()
    if schedule.get("attempt_date") == day:
        attempts = schedule.get("cycle_attempts")
        if type(attempts) is not int or not 1 <= attempts <= MAX_ATTEMPTS:
            raise ValueError("invalid persisted daily attempt count")
        status = schedule.get("cycle_status")
        if status == "ok" or attempts >= MAX_ATTEMPTS:
            return False
        if status not in {"error", "running"}:
            raise ValueError("invalid persisted daily cycle status")
        retry_at = schedule.get("next_retry_epoch")
        if type(retry_at) not in (int, float) or not math.isfinite(retry_at):
            raise ValueError("invalid persisted daily retry clock")
        return current.timestamp() >= retry_at
    return schedule.get("last_run_date") != day


def begin(schedule: dict, *, now: datetime | None = None) -> dict:
    """Persist BEFORE provider IO so restart cannot refund an attempted cycle."""
    current = _clock(now)
    day = current.date().isoformat()
    previous = schedule.get("cycle_attempts", 0) if schedule.get("attempt_date") == day else 0
    if type(previous) is not int or not 0 <= previous < MAX_ATTEMPTS:
        raise ValueError("daily retry budget exhausted or invalid")
    count = previous + 1
    return dict(schedule, attempt_date=day, cycle_attempts=count, cycle_status="running",
                next_retry_epoch=current.timestamp() + RETRY_SECONDS[count-1],
                updated_at=current.astimezone(timezone.utc).isoformat())


def finish(schedule: dict, failures: list[str], *, symbols_count: int,
           now: datetime | None = None) -> dict:
    current = _clock(now)
    count = schedule.get("cycle_attempts")
    if schedule.get("cycle_status") != "running" or type(count) is not int or not 1 <= count <= MAX_ATTEMPTS:
        raise ValueError("daily cycle was not reserved")
    result = dict(schedule, cycle_status="error" if failures else "ok",
                  failed_count=len(failures), symbols_count=symbols_count,
                  updated_at=current.astimezone(timezone.utc).isoformat())
    if failures:
        result["next_retry_epoch"] = current.timestamp() + RETRY_SECONDS[count-1]
    else:
        result["last_run_date"] = current.date().isoformat()
        result["next_retry_epoch"] = None
    return result
