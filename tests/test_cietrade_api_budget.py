"""cieTrade API call budget: every call is counted in a ledger, and the poller reads
postings once an hour (or when a job leaves the open list) instead of on every poll."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

SRC = Path(__file__).resolve().parent.parent / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import cietrade_api as api  # noqa: E402
import cietrade_inbound as inbound  # noqa: E402
import cietrade_poll as poll  # noqa: E402
from tests.test_cietrade import CREDS, job  # noqa: E402


@pytest.fixture(autouse=True)
def clean_calls():
    api.CALLS.clear()
    yield
    api.CALLS.clear()


@pytest.fixture
def poll_dirs(tmp_path, monkeypatch):
    monkeypatch.setattr(poll, "POLLS", tmp_path / "polls.jsonl")
    monkeypatch.setattr(poll, "POSTED", tmp_path / "posted.csv")
    monkeypatch.setattr(poll, "SNAPSHOTS", tmp_path / "snapshots")
    monkeypatch.setattr(poll, "CIETRADE_API_CALLS_PATH", tmp_path / "api_calls.csv")
    monkeypatch.setenv("CIETRADE_USER_ID", "u@example.com")
    monkeypatch.setenv("CIETRADE_API_KEY", "k")
    return tmp_path


# ---- the ledger ------------------------------------------------------------

def test_every_request_is_counted_even_when_it_fails() -> None:
    ok = lambda url, headers: json.dumps([{"JobNo": "1"}, {"JobNo": "2"}]).encode()
    bad = lambda url, headers: json.dumps([{"INPUT ERROR": "Bad date"}]).encode()
    assert len(api.request(CREDS, "ListConvertingJobs", _fetch=ok, Status="WORK")) == 2
    with pytest.raises(api.CieTradeError):
        api.request(CREDS, "TradingInquiry", _fetch=bad)
    assert [(c["endpoint"], c["ok"], c["rows"]) for c in api.CALLS] == [("ListConvertingJobs", True, 2), ("TradingInquiry", False, 0)]
    assert api.CALLS[1]["error"].startswith("CieTradeError: Bad date")


def test_record_calls_keeps_one_row_per_day_program_and_endpoint(tmp_path) -> None:
    path = tmp_path / "api_calls.csv"
    api.CALLS.extend([{"ts": "2026-12-23T07:00:00", "endpoint": "ListConvertingJobs", "ok": True, "rows": 7, "ms": 900, "error": None},
                      {"ts": "2026-12-23T07:00:01", "endpoint": "ListConvertingJobs", "ok": True, "rows": 12, "ms": 1100, "error": None},
                      {"ts": "2026-12-23T07:10:00", "endpoint": "ListConvertingJobs", "ok": False, "rows": 0, "ms": 300, "error": "HTTPError: 500"}])
    out = api.record_calls("poll", path)
    assert api.CALLS == [] and len(out) == 1
    assert out.iloc[0][["date", "program", "endpoint", "calls", "failed", "rows", "ms"]].tolist() == ["2026-12-23", "poll", "ListConvertingJobs", 3, 1, 19, 2300]
    api.CALLS.append({"ts": "2026-12-23T08:00:00", "endpoint": "TradingInquiry", "ok": True, "rows": 40, "ms": 500, "error": None})
    api.CALLS.append({"ts": "2026-12-24T06:00:00", "endpoint": "ListConvertingJobs", "ok": True, "rows": 7, "ms": 800, "error": None})
    out = api.record_calls("poll", path)
    assert out[["date", "program", "endpoint", "calls"]].values.tolist() == [
        ["2026-12-23", "poll", "ListConvertingJobs", 3], ["2026-12-23", "poll", "TradingInquiry", 1], ["2026-12-24", "poll", "ListConvertingJobs", 1]]
    api.CALLS.append({"ts": "2026-12-24T06:00:00", "endpoint": "ListConvertingJobs", "ok": True, "rows": 7, "ms": 800, "error": None})
    out = api.record_calls("inbound", path)                      # another program is its own row
    assert out["program"].tolist() == ["poll", "poll", "inbound", "poll"]           # sorted by date, program, endpoint
    assert pd.read_csv(path).equals(out)
    assert api.record_calls("poll", path).equals(out)            # nothing to add: the ledger is returned unchanged


def test_usage_summarises_the_ledger_and_the_poll_log(tmp_path) -> None:
    path = tmp_path / "api_calls.csv"
    pd.DataFrame([["2026-12-23", "poll", "ListConvertingJobs", 160, 2, 1000, 5000], ["2026-12-20", "poll", "ListConvertingJobs", 170, 0, 1000, 5000],
                  ["2026-12-01", "inbound", "TradingInquiry", 1, 0, 300, 2000], ["2026-11-01", "poll", "ListConvertingJobs", 300, 0, 0, 0]],
                 columns=api.LEDGER_COLUMNS).to_csv(path, index=False)
    (tmp_path / "polls.jsonl").write_text("".join(json.dumps(r) + "\n" for r in [
        {"ts": "2026-12-22T10:00:00", "ok": True}, {"ts": "2026-12-22T10:10:00", "ok": False},
        {"ts": "2026-12-23T10:00:00", "ok": True, "posted_checked": False}, {"ts": "2026-12-23T10:10:00", "ok": True, "posted_checked": True}]))
    u = api.usage(path, today="2026-12-23")
    assert u["windows"]["today"]["calls"] == 160 and u["windows"]["today"]["failed"] == 2
    assert u["windows"]["last_7_days"]["calls"] == 330 and u["windows"]["last_30_days"]["by_endpoint"] == {"inbound/TradingInquiry": 1, "poll/ListConvertingJobs": 330}
    assert u["poll_log"]["polls"] == 4 and u["poll_log"]["calls_per_day_max"] == 3 and u["poll_log"]["last_30_days"] == 6   # 2+1 then 1+2
    text = api.format_usage(u)
    assert "today" in text and "330 calls" in text and "poll log: 4 polls" in text
    assert api.usage(tmp_path / "none.csv", polls_path=tmp_path / "none.jsonl")["windows"]["today"]["calls"] == 0


def test_inbound_fetch_is_two_counted_calls(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(api, "CIETRADE_API_CALLS_PATH", tmp_path / "api_calls.csv")
    monkeypatch.setattr(api, "_request", lambda url, headers: json.dumps([{"WorksheetNo": "PR-1"}] if "TradingInquiry" in url else [{"status": "OPEN"}]).encode())
    lines, pos = inbound.fetch(days=30, creds=CREDS)
    assert len(lines) == 1 and len(pos) == 1
    led = pd.read_csv(tmp_path / "api_calls.csv")
    assert led[["program", "endpoint", "calls"]].values.tolist() == [["inbound", "ListOrders", 1], ["inbound", "TradingInquiry", 1]]


# ---- the poller ------------------------------------------------------------

def _fetcher(state):
    """A poll fetch that goes through api.request (so the ledger counts it) against a fake HTTP layer."""
    def http(url, headers):
        status = "WORK" if "Status=WORK" in url else "POSTED"
        state["calls"].append(status)
        if status == "WORK":
            rows = [job(no, "EXTRUDER", "2026-12-23", "6:05AM", qty) for no, qty in state["open"].items()]
        else:
            rows = [job(no, "EXTRUDER", "2026-12-23", "6:05AM", qty, status="Posted", post="2026-12-23") for no, qty in state["posted"].items()]
        return json.dumps(rows).encode()
    return lambda creds, **f: api.list_converting_jobs(creds, _fetch=http, **f)


def test_postings_are_read_hourly_or_when_a_job_leaves_the_open_list(poll_dirs, monkeypatch) -> None:
    state = {"calls": [], "open": {1: 100.0, 2: 50.0}, "posted": {}}
    fetch = _fetcher(state)
    clock = {"now": pd.Timestamp("2026-12-23 07:00:00")}

    class FakeDT(poll.datetime):
        @classmethod
        def now(cls):
            return clock["now"].to_pydatetime()
    monkeypatch.setattr(poll, "datetime", FakeDT)

    class FakeTime:                                               # the ledger stamps each call with time.strftime
        time = staticmethod(api.time.time)
        strftime = staticmethod(lambda fmt: clock["now"].strftime(fmt))
    monkeypatch.setattr(api, "time", FakeTime)

    r1 = poll.poll(fetch=fetch)                                   # first poll: both calls
    assert r1["posted_checked"] and r1["posted_why"] == "first poll" and r1["calls"] == 2 and r1["open_ids"] == [1, 2]
    clock["now"] += pd.Timedelta(minutes=10)
    state["open"][1] = 400.0
    r2 = poll.poll(fetch=fetch)                                   # ten minutes on, nothing left: one call
    assert not r2["posted_checked"] and r2["posted_why"] is None and r2["calls"] == 1 and r2["posted_recent"] is None and r2["changed"]
    clock["now"] += pd.Timedelta(minutes=10)
    del state["open"][2]; state["posted"][2] = 50.0
    r3 = poll.poll(fetch=fetch)                                   # job 2 posted: read the postings at once
    assert r3["posted_checked"] and r3["posted_why"].startswith("job(s) left the open list: 2") and r3["calls"] == 2 and r3["posted_new"] == 1
    for _ in range(5):                                            # the next 50 minutes: one call each
        clock["now"] += pd.Timedelta(minutes=10)
        assert poll.poll(fetch=fetch)["calls"] == 1
    clock["now"] += pd.Timedelta(minutes=10)
    r9 = poll.poll(fetch=fetch)                                   # an hour since the last check
    assert r9["posted_checked"] and r9["posted_why"] == "last check 60 min ago" and r9["calls"] == 2
    assert state["calls"].count("POSTED") == 3 and state["calls"].count("WORK") == 9
    led = pd.read_csv(poll_dirs / "api_calls.csv")
    assert led[["date", "program", "endpoint", "calls", "failed"]].values.tolist() == [["2026-12-23", "poll", "ListConvertingJobs", 12, 0]]
    recs = [json.loads(l) for l in (poll_dirs / "polls.jsonl").read_text().splitlines()]
    assert [r["calls"] for r in recs] == [2, 1, 2, 1, 1, 1, 1, 1, 2]


def test_postings_due_handles_old_records_and_failures(poll_dirs) -> None:
    now = poll.datetime(2026, 12, 23, 9, 0, 0)
    assert poll.postings_due(None, [1], now) == "first poll"
    assert poll.postings_due({"ts": "2026-12-23T08:50:00", "ok": True, "open_hash": "x"}, [1], now) == "no open list to compare"   # a record from before the throttle
    (poll_dirs / "polls.jsonl").write_text(json.dumps({"ts": "2026-12-23T08:50:00", "ok": True, "open_ids": [1], "posted_checked": True}) + "\n")
    assert poll.postings_due({"ts": "2026-12-23T08:50:00", "ok": True, "open_ids": [1]}, [1], now) is None
    assert poll.postings_due({"ts": "2026-12-23T08:50:00", "ok": True, "open_ids": [1]}, [1], now, every_min=5) == "last check 10 min ago"
    assert poll.postings_due({"ts": "2026-12-23T08:50:00", "ok": True, "open_ids": [1, 3]}, [1, 2], now) == "job(s) left the open list: 3"


def test_a_failed_poll_still_counts_its_call(poll_dirs) -> None:
    def fetch(creds, **f):
        raise ConnectionError("down")
    r = poll.poll(fetch=fetch)
    assert not r["ok"] and r["calls"] == 1                        # the attempt is counted in the poll record
    assert not (poll_dirs / "api_calls.csv").exists()              # the injected fetch never reached request(), so the ledger has nothing
    api.CALLS.append({"ts": "2026-12-23T07:00:00", "endpoint": "ListConvertingJobs", "ok": False, "rows": 0, "ms": 100, "error": "HTTPError: 500"})
    r = poll.poll(fetch=fetch)
    assert r["calls"] == 1 and pd.read_csv(poll_dirs / "api_calls.csv")["failed"].tolist() == [1]   # a real failed call is written


def test_dry_run_writes_no_ledger(poll_dirs) -> None:
    state = {"calls": [], "open": {1: 100.0}, "posted": {}}
    r = poll.poll(dry_run=True, fetch=_fetcher(state))
    assert r["dry_run"] and r["calls"] == 2 and not (poll_dirs / "api_calls.csv").exists() and api.CALLS == []
