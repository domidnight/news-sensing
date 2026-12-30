"""Read-only Neon Free plan quota watchdog. Never connects to Postgres.

Only quota alert levels (not exact account metrics or credentials) go into
the public GitHub Actions logs. Missing credentials leave the monitor disabled.
"""
import json
import math
import os
import re
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

API = "https://console.neon.tech/api/v2"
FREE_LIMITS = {
    "compute": 100 * 3600,  # CU-seconds
    "transfer": 5_000_000_000,
    "storage": 1_000_000_000,
}
THRESHOLDS = (60, 80, 90)


def number(value):
    if isinstance(value, bool):
        raise ValueError("Missing usage metric")
    parsed = float(value)
    if not math.isfinite(parsed) or parsed < 0:
        raise ValueError("Invalid usage metric")
    return parsed


def timestamp(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def get_json(path, key):
    request = Request(API + path, headers={
        "Authorization": "Bearer " + key,
        "Accept": "application/json",
        "User-Agent": "GPA-News-Quota-Watch/1.0",
    })
    try:
        with urlopen(request, timeout=20) as response:
            return json.load(response)
    except HTTPError as exc:
        raise RuntimeError(f"Neon Management API returned HTTP {exc.code}") from None
    except URLError:
        raise RuntimeError("Neon Management API is unreachable") from None


def evaluate(project, branches, now):
    start = timestamp(project.get("consumption_period_start"))
    end = timestamp(project.get("consumption_period_end"))
    # Some API responses omit the end date. Only infer a calendar boundary
    # when the reported start itself is a UTC calendar-month boundary.
    if end is None and start and start.day == 1 and start.hour == start.minute == start.second == 0:
        year, month = start.year, start.month
        end = start.replace(year=year + (month == 12), month=1 if month == 12 else month + 1)
    period = start.strftime("%Y-%m-%d") if start else "unconfirmed-" + now.strftime("%Y-%m")

    usage = {
        "compute": number(project["compute_time_seconds"]),
        "transfer": number(project["data_transfer_bytes"]),
        "storage": sum(number(branch["logical_size"]) for branch in branches),
    }
    # Project-level custom caps can be smaller than the Free allowance.
    limits = dict(FREE_LIMITS)
    caps = (project.get("settings") or {}).get("quota") or {}
    for metric, field in (("compute", "compute_time_seconds"), ("transfer", "data_transfer_bytes")):
        if caps.get(field) is not None:
            cap = number(caps[field])
            if cap > 0:
                limits[metric] = min(limits[metric], cap)

    ratios = {name: 100 * usage[name] / limits[name] for name in usage}
    alerts = []
    for name, pct in ratios.items():
        crossed = [level for level in THRESHOLDS if pct >= level]
        if crossed:
            alerts.append(f"{name}-{crossed[-1]}")
            continue
        # Flag a potentially excessive pace before the first threshold.
        # No projection for storage (continuous, not a monthly allowance).
        if name in ("compute", "transfer") and start and end and start < now < end:
            elapsed = (now - start).total_seconds()
            duration = (end - start).total_seconds()
            if elapsed >= 3 * 86400 and pct >= 20 and pct * duration / elapsed >= 90:
                alerts.append(f"{name}-projected")
    return period, alerts


def emit(period, alerts, configured=True):
    alert_id = "_".join(alerts) if alerts else "none"
    output_path = os.environ.get("GITHUB_OUTPUT")
    if output_path:
        with open(output_path, "a", encoding="utf-8") as out:
            out.write(f"period={period}\nalert={alert_id}\n")
    line = ("Neon quota monitor inactive: set NEON_API_KEY and NEON_PROJECT_ID in GitHub Actions secrets."
            if not configured else "Neon quota monitor: " +
            (", ".join(alerts) + " (warning threshold reached)" if alerts else "below all warning thresholds."))
    print(line)
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as out:
            out.write("## Neon usage monitoring\n\n" + line + "\n")


def main():
    api_key = os.environ.get("NEON_API_KEY", "").strip()
    project_id = os.environ.get("NEON_PROJECT_ID", "").strip()
    if not api_key or not project_id:
        emit("not-configured", [], configured=False)
        return
    if not re.fullmatch(r"[A-Za-z0-9_-]+", project_id):
        raise RuntimeError("Invalid NEON_PROJECT_ID format.")
    path = "/projects/" + quote(project_id, safe="")
    project = get_json(path, api_key)["project"]
    branches = get_json(path + "/branches", api_key)["branches"]
    if not branches:
        raise RuntimeError("Neon returned no branch storage metrics.")
    period, alerts = evaluate(project, branches, datetime.now(timezone.utc))
    emit(period, alerts)


if __name__ == "__main__":
    main()
