"""cieTrade .NET API client — ListConvertingJobs (Converting Job Inquiry).

Reference: cieTrade "ListConvertingJobs endpoint reference" v1.0 (2026-09-16) and
https://cietrade.helpscoutdocs.com/article/1689-list-converting-jobs

    GET https://api.cietrade.net/ListConvertingJobs?UserID=<email>&<filters>
    Authorization: Bearer <API key>        Accept: application/json

Filters (all optional, case-insensitive): JobNo, DateType (JOB|POST), DateFrom,
DateTo, Warehouse, WarehouseStatus (SCHEDULED|IN PROCESS|COMPLETED),
Status (WORK|POSTED|ALL), Machine, Dept, Operator, FinishedProduct.
Errors come back as HTTP 200 with ``[{"ERROR": "..."}]``.

``normalize`` reshapes the JSON rows into the column layout of the manual
Converting Inquiry CSV export, so everything downstream reads one format.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import pandas as pd

from config import CIETRADE_API_CALLS_PATH, CIETRADE_BASE_URL, CIETRADE_CONFIG_PATH

TIMEOUT_S = 180  # the API's own database timeout

# Every call made through request() in this process, until record_calls() writes them to
# the ledger. cieTrade meters calls, so a new caller goes through request() and flushes.
CALLS: list[dict] = []
LEDGER_COLUMNS = ["date", "program", "endpoint", "calls", "failed", "rows", "ms"]

# API field -> CSV export column (order matches the export file)
FIELD_MAP = [
    ("JobNo", "Job No"), ("JobDate", "Job Date"), ("Warehouse", "Warehouse"),
    ("WarehouseStatus", "Warehouse Status"), ("Machine", "Machine"), ("Status", "Status"),
    ("PostDate", "Post Date"), ("StartTime", "Start-Time"), ("EndTime", "End-Time"),
    ("ElapsedTime", "Elapsed-Time"), ("UOM", "UOM"), ("InputQty", "Input Qty"),
    ("OutputQty", "Output Qty"), ("YieldLossQty", "Yield Loss Qty"), ("Department", "Department"),
    ("Description", "Description"), ("InputValue", "Input Value"), ("OutputValue", "Output Value"),
    ("Expenses", "Expenses"), ("UserDefined1", "User Defined 1"), ("UserDefined2", "UserDefined2"),
    ("InputUnits", "Input Units"), ("OutputUnits", "Output Units"),
    ("Operator", "Operator"), ("FinishedProduct", "Finished Product"),
]
EXPORT_COLUMNS = [c for _, c in FIELD_MAP]
NUMERIC = {"Input Qty", "Output Qty", "Yield Loss Qty", "Input Value", "Output Value", "Expenses"}
DATES = {"Job Date", "Post Date"}


class CieTradeError(RuntimeError):
    """The API answered, but with an error payload."""


def load_credentials(path: Path = CIETRADE_CONFIG_PATH) -> dict[str, str]:
    """Environment first (CI / one-off shells), then the local config file."""
    user, key = os.environ.get("CIETRADE_USER_ID"), os.environ.get("CIETRADE_API_KEY")
    if user and key:
        return {"base_url": os.environ.get("CIETRADE_BASE_URL", CIETRADE_BASE_URL), "user_id": user, "api_key": key}
    if not path.exists():
        raise FileNotFoundError(
            f"cieTrade credentials not found. Create {path} as "
            '{"user_id": "<cieTrade login email>", "api_key": "<API token from Settings > Integration>"} '
            "with permissions 600, or set CIETRADE_USER_ID and CIETRADE_API_KEY.")
    cfg = json.loads(path.read_text())
    missing = [k for k in ("user_id", "api_key") if not cfg.get(k)]
    if missing:
        raise KeyError(f"{path} is missing {', '.join(missing)}")
    cfg.setdefault("base_url", CIETRADE_BASE_URL)
    return cfg


def _request(url: str, headers: dict[str, str]) -> bytes:
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
        return resp.read()


def request(creds: dict[str, str], endpoint: str, _fetch=None, **params: Any) -> list[dict]:
    """One cieTrade API call: GET ``endpoint`` with the given filters, return the JSON rows.

    Empty/None filter values are dropped (the API treats a missing parameter as "all").
    The call is counted in CALLS whether it succeeds or not; ``_fetch`` is injectable for
    tests. The key travels in the Authorization header, never in the URL."""
    _fetch = _fetch or _request
    q = {"UserID": creds["user_id"]}
    q.update({k: str(v) for k, v in params.items() if v not in (None, "")})
    url = f"{creds['base_url'].rstrip('/')}/{endpoint}?{urllib.parse.urlencode(q)}"
    headers = {"Authorization": f"Bearer {creds['api_key']}", "Accept": "application/json"}
    entry = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "endpoint": endpoint, "ok": False, "rows": 0, "ms": 0, "error": None}
    CALLS.append(entry)
    t0 = time.time()
    try:
        body = _fetch(url, headers)
        try:
            data = json.loads(body)
        except json.JSONDecodeError as e:
            raise CieTradeError(f"non-JSON response ({len(body)} bytes): {body[:120]!r}") from e
        if isinstance(data, dict):
            data = [data]
        if data and isinstance(data[0], dict) and ("ERROR" in data[0] or "INPUT ERROR" in data[0]):
            raise CieTradeError(str(data[0].get("ERROR") or data[0].get("INPUT ERROR")))
    except Exception as e:  # noqa: BLE001 — counted, then re-raised
        entry["error"] = redact(f"{e.__class__.__name__}: {e}")
        raise
    finally:
        entry["ms"] = int((time.time() - t0) * 1000)
    entry["ok"], entry["rows"] = True, len(data)
    return data


def list_converting_jobs(creds: dict[str, str], _fetch=None, **filters: Any) -> list[dict]:
    """Call ListConvertingJobs with the given filters; return the JSON rows."""
    return request(creds, "ListConvertingJobs", _fetch=_fetch, **filters)


def record_calls(program: str, path: Path | None = None, calls: list[dict] | None = None) -> pd.DataFrame:
    """Add this process's calls to the ledger (one row per day, program and endpoint) and
    forget them. The ledger is the record cieTrade's metering can be checked against."""
    path = Path(path or CIETRADE_API_CALLS_PATH)
    calls = CALLS if calls is None else calls
    if not calls:
        return pd.read_csv(path) if path.exists() else pd.DataFrame(columns=LEDGER_COLUMNS)
    new = pd.DataFrame(calls)
    new["date"] = new["ts"].str[:10]
    new["program"] = program
    new["failed"] = (~new["ok"].astype(bool)).astype(int)
    new["calls"] = 1
    agg = new.groupby(["date", "program", "endpoint"], as_index=False)[["calls", "failed", "rows", "ms"]].sum()
    old = pd.read_csv(path) if path.exists() else pd.DataFrame(columns=LEDGER_COLUMNS)
    both = pd.concat([old[LEDGER_COLUMNS], agg[LEDGER_COLUMNS]], ignore_index=True)
    out = both.groupby(["date", "program", "endpoint"], as_index=False)[["calls", "failed", "rows", "ms"]].sum()
    out = out.sort_values(["date", "program", "endpoint"]).reset_index(drop=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    out.to_csv(tmp, index=False)
    tmp.replace(path)
    calls.clear()
    return out


def usage(path: Path | None = None, polls_path: Path | None = None, today: str | None = None) -> dict:
    """Calls per endpoint and program: today, the last 7 days and the last 30 days, from the
    ledger; and the poll log's own history (two calls per successful poll, one per failed)
    for the months before the ledger existed."""
    path = Path(path or CIETRADE_API_CALLS_PATH)
    today = pd.Timestamp(today) if today else pd.Timestamp.today().normalize()
    led = pd.read_csv(path) if path.exists() else pd.DataFrame(columns=LEDGER_COLUMNS)
    led["date"] = pd.to_datetime(led["date"]) if len(led) else pd.Series([], dtype="datetime64[ns]")
    out: dict = {"ledger_from": led["date"].min().strftime("%Y-%m-%d") if len(led) else None, "windows": {}}
    for name, days in (("today", 1), ("last_7_days", 7), ("last_30_days", 30)):
        w = led[(led["date"] > today - pd.Timedelta(days=days)) & (led["date"] <= today)]
        g = w.groupby(["program", "endpoint"])[["calls", "failed"]].sum()
        out["windows"][name] = {"calls": int(w["calls"].sum()), "failed": int(w["failed"].sum()),
                                "by_endpoint": {f"{p}/{e}": int(r["calls"]) for (p, e), r in g.iterrows()}}
    polls_path = Path(polls_path) if polls_path else path.parent / "polls.jsonl"
    if polls_path.exists():
        rows = [json.loads(l) for l in polls_path.read_text().splitlines() if l.strip()]
        pl = pd.DataFrame(rows)
        if len(pl):
            pl["day"] = pd.to_datetime(pl["ts"]).dt.normalize()
            if "posted_checked" not in pl.columns:
                pl["posted_checked"] = True
            pl["posted_checked"] = pl["posted_checked"].fillna(True).astype(bool)
            est = 1 + (pl["ok"].astype(bool) & pl["posted_checked"]).astype(int)      # one WORK call, plus the postings call
            pl["est"] = pd.to_numeric(pl["calls"], errors="coerce").fillna(est) if "calls" in pl.columns else est
            daily = pl.groupby("day")["est"].sum()
            out["poll_log"] = {"polls": int(len(pl)), "days": int(len(daily)), "calls_per_day_median": float(daily.median()),
                               "calls_per_day_max": int(daily.max()), "last_30_days": int(daily[daily.index > today - pd.Timedelta(days=30)].sum())}
    return out


def format_usage(u: dict) -> str:
    lines = [f"cieTrade API calls (ledger from {u.get('ledger_from') or 'today'})"]
    for name, w in u["windows"].items():
        lines.append(f"  {name:13s} {w['calls']:6d} calls, {w['failed']} failed" + ("" if not w["by_endpoint"] else
                     "  (" + ", ".join(f"{k} {v}" for k, v in w["by_endpoint"].items()) + ")"))
    if u.get("poll_log"):
        p = u["poll_log"]
        lines.append(f"  poll log: {p['polls']} polls over {p['days']} days, about {p['calls_per_day_median']:.0f} calls/day "
                     f"(max {p['calls_per_day_max']}), {p['last_30_days']} in the last 30 days")
    return "\n".join(lines)


def redact(text: object, limit: int = 200) -> str:
    """An error message fit for a public log: no user id or e-mail, no API key, no query
    string, no local path. The poll log is committed, so every stored error goes through here."""
    t = str(text if text is not None else "")
    t = re.sub(r"(Bearer|Basic)\s+\S+", r"\1 ***", t, flags=re.IGNORECASE)
    t = re.sub(r"\?[^\s'\"]*", "?***", t)                                   # query strings carry UserID=...
    t = re.sub(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+", "***@***", t)
    t = re.sub(r"(?:/(?:home|Users|root|tmp)|[A-Za-z]:\\)[^\s'\":,;)]*", "<path>", t)
    t = re.sub(r"(?i)(user\s*id|api[_ -]?key|password|token)(\s*[:=]\s*)\S+", r"\1\2***", t)
    return t[:limit]


def _num(v: Any) -> float:
    if v is None or v == "":
        return float("nan")
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).replace(",", "").strip())
    except ValueError:
        return float("nan")


def normalize(rows: list[dict]) -> pd.DataFrame:
    """JSON rows -> DataFrame in the manual export's column layout.

    Quantities become floats (the API sends formatted strings), dates become
    ISO ``YYYY-MM-DD`` strings (null -> empty), job numbers become ints.
    """
    out: list[dict] = []
    for r in rows:
        rec: dict[str, Any] = {}
        for api, col in FIELD_MAP:
            v = r.get(api)
            if col in NUMERIC:
                rec[col] = _num(v)
            elif col in DATES:
                rec[col] = str(v)[:10] if v else ""
            elif col == "Job No":
                rec[col] = int(str(v).strip()) if v not in (None, "") else None
            elif col in ("Input Units", "Output Units"):
                rec[col] = int(_num(v)) if v not in (None, "") and _num(v) == _num(v) else 0
            else:
                rec[col] = "" if v is None else str(v).strip()
        out.append(rec)
    df = pd.DataFrame(out, columns=EXPORT_COLUMNS)
    return df.sort_values(["Job Date", "Job No"], kind="stable").reset_index(drop=True) if len(df) else df


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="cieTrade API client; --usage prints the call ledger summary")
    ap.add_argument("--usage", action="store_true", help="calls per endpoint today, last 7 and last 30 days")
    a = ap.parse_args()
    if a.usage:
        print(format_usage(usage()))
