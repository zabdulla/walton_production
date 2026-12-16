"""Live-polling pipeline: the December review's nine findings, each pinned by a test.

1 a job owning no weekday shift-day no longer crashes attribution; 2 a job that leaves the
open list without posting is closed and not counted open; 3 a clock row off the job's days
is "weekend"/"closure"/"changeover" by the calendar; 4 the live open-jobs figure follows the
last good poll; 5 the live day is the clock's day; 6 the posting is the job's final change;
7 stored poll errors are redacted; 8 the snapshot hash compares with the last good poll;
9 the shift tag is read case- and space-tolerantly, by one parser."""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

SRC = Path(__file__).resolve().parent.parent / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import cietrade_api as api  # noqa: E402
import cietrade_daily as daily  # noqa: E402
import cietrade_live as live  # noqa: E402
import cietrade_model as model  # noqa: E402
import cietrade_poll as poll  # noqa: E402
from config import shift_tag, strip_shift_tag  # noqa: E402


def job(no, machine, job_date, start, qty, status="Work", post="", units=0):
    return {"JobNo": str(no), "JobDate": f"{job_date}T00:00:00", "Warehouse": "Plus Monroe Warehouse",
            "WarehouseStatus": "IN PROCESS" if status == "Work" else "COMPLETED", "Machine": machine, "Status": status,
            "PostDate": f"{post}T00:00:00" if post else None, "Operator": None, "StartTime": start, "EndTime": None,
            "ElapsedTime": None, "Department": "Plus Materials", "UOM": "LBS", "Expenses": 0, "InputQty": "0.000",
            "OutputQty": f"{qty:.3f}", "YieldLossQty": "0", "Description": "", "InputValue": 0, "OutputValue": 0,
            "UserDefined1": "", "UserDefined2": "", "FinishedProduct": "", "InputUnits": 0, "OutputUnits": units}


def write_api_dir(tmp_path: Path, snapshots: list, polls: list | None = None, posted: list | None = None) -> Path:
    """``snapshots``: (ts, [job dicts]) — the open list at that poll, as the poller writes it.
    ``polls``: poll records (dicts, or timestamps for plain ok polls); default one ok poll per snapshot.
    ``posted``: (first seen ts, [posted job dicts])."""
    api_dir = tmp_path / "cietrade"
    (api_dir / "snapshots").mkdir(parents=True)
    frames = []
    for ts, rows in snapshots:
        df = api.normalize(rows)
        df.insert(0, "Snapshot", ts)
        frames.append(df)
    if frames:
        pd.concat(frames).to_csv(api_dir / "snapshots" / "all.csv", index=False)
    for ts, rows in posted or []:
        poll.upsert_posted(api.normalize(rows), datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S"), api_dir / "posted.csv")
    recs = polls if polls is not None else [ts for ts, _ in snapshots]
    with (api_dir / "polls.jsonl").open("w") as fh:
        for r in recs:
            rec = r if isinstance(r, dict) else {"ts": r, "ok": True, "changed": True}
            fh.write(json.dumps(rec) + "\n")
    (tmp_path / "exports").mkdir(exist_ok=True)
    return api_dir


def run_model(tmp_path: Path, api_dir: Path) -> dict:
    return model.run(export_dir=tmp_path / "exports", api_dir=api_dir, aggregate=None, verbose=False)


def by_cell(cov: pd.DataFrame) -> dict:
    """Pounds per (date, shift, line), summed over the rows the clock split out."""
    c = cov.dropna(subset=["lbs"])
    out: dict = {}
    for d, s, ln, v in zip(c["Date"], c["Shift"], c["line"], c["lbs"]):
        out[(d.strftime("%m-%d"), s, ln)] = out.get((d.strftime("%m-%d"), s, ln), 0) + round(float(v))
    return out


# 1 ---------------------------------------------------------------------------

def test_a_job_that_owns_no_shift_day_is_attributed_not_a_crash(tmp_path) -> None:
    """An untagged Extruder job opened and run on Saturday Oct 17, posted Monday with 200 lbs
    more than its last snapshot: it owns no weekday shift-day, every pound still lands on Saturday."""
    sat = [("2026-10-17T09:00:00", [job(700, "EXTRUDER", "2026-10-17", "8:00AM", 0)]),
           ("2026-10-17T09:10:00", [job(700, "EXTRUDER", "2026-10-17", "8:00AM", 1500)]),
           ("2026-10-17T09:20:00", [])]
    api_dir = write_api_dir(tmp_path, sat, polls=[s[0] for s in sat] + ["2026-10-19T07:00:00"],
                            posted=[("2026-10-19T07:00:00", [job(700, "EXTRUDER", "2026-10-17", "8:00AM", 1700, status="Posted", post="2026-10-19")])])
    res = run_model(tmp_path, api_dir)
    cells = by_cell(res["cov"])
    assert cells == {("10-17", "1st", "EXTRUDER"): 1700}
    assert res["flags"]["kind"].tolist() == ["weekend"] and int(res["flags"]["lbs"].sum()) == 1700
    assert res["meta"]["open_jobs"] == 0


def test_attribution_with_no_coverage_rows_at_all(tmp_path) -> None:
    """Coverage can be empty (every job on a weekend): the frame still has its columns."""
    cov = model.coverage(pd.DataFrame(columns=["line", "shift", "machine", "Job Date", "Post Date", "start_dt", "closed_at"]),
                         set(), pd.Timestamp("2026-10-19"))
    assert list(cov.columns) == ["Date", "Shift", "line", "Machine", "job", "mode"] and cov.empty


# 2 ---------------------------------------------------------------------------

def _two_jobs(ts, a_qty, b_qty=None):
    rows = [job(801, "EXTRUDER", "2026-11-09", "6:05AM", a_qty)]
    if b_qty is not None:
        rows.append(job(802, "AUTO-TIE BALER", "2026-11-09", "6:10AM", b_qty))
    return ts, rows


def test_a_job_that_leaves_the_open_list_without_posting_is_closed(tmp_path) -> None:
    """Job 802 is in the 9:00 and 9:10 snapshots, gone at 9:20 with no posting (deleted in
    cieTrade). It keeps its pounds, is no longer open, and owns no later shift-day."""
    snaps = [_two_jobs("2026-11-09T09:00:00", 100, 0), _two_jobs("2026-11-09T09:10:00", 400, 900), _two_jobs("2026-11-09T09:20:00", 500)]
    api_dir = write_api_dir(tmp_path, snaps, polls=[s[0] for s in snaps] + ["2026-11-10T15:00:00"])
    res = run_model(tmp_path, api_dir)
    m = res["jobs"].set_index("Job No")
    assert bool(m.at[802, "vanished"]) and m.at[802, "vanished_at"] == pd.Timestamp("2026-11-09 09:20") and not bool(m.at[801, "vanished"])
    assert res["meta"]["open_jobs"] == 1 and res["meta"]["open_lbs"] == 500 and res["meta"]["vanished_jobs"] == [802]
    cells = by_cell(res["cov"])
    assert cells[("11-09", "1st", "AUTO-TIE BALER")] == 900 and cells[("11-09", "1st", "EXTRUDER")] == 500
    cov = res["cov"]
    gone = cov[cov["job"] == 802]
    assert gone["mode"].tolist() == ["exact"]                       # not "partial": nothing more is coming
    assert gone["Date"].tolist() == [pd.Timestamp("2026-11-09")]    # owns nothing after it vanished
    assert any("left cieTrade's open list without a posting" in w and "802" in w for w in res["meta"]["warnings"])
    st = daily.build_status(res, from_date="2026-11-01", labor_path=tmp_path / "no-labor.xlsx", api_dir=api_dir)
    assert st["open_jobs"] == 1
    assert ["2026-11-09", "2nd", "AUTO TIE BALER"] not in st["awaiting"] and ["2026-11-10", "1st", "AUTO TIE BALER"] not in st["awaiting"]


def test_an_open_list_that_empties_closes_every_job_at_that_poll(tmp_path) -> None:
    """An empty open list writes no snapshot rows: the ok poll that counted zero open jobs
    is where the jobs vanished."""
    snaps = [_two_jobs("2026-11-09T09:00:00", 100, 0), _two_jobs("2026-11-09T09:10:00", 400, 900)]
    polls = [s[0] for s in snaps] + [{"ts": "2026-11-09T09:20:00", "ok": False, "changed": False, "error": "HTTPError: 500"},
                                     {"ts": "2026-11-09T09:30:00", "ok": True, "changed": True, "open_jobs": 0, "monroe_open": 0, "open_lbs": 0.0}]
    res = run_model(tmp_path, write_api_dir(tmp_path, snaps, polls=polls))
    m = res["jobs"].set_index("Job No")
    assert m["vanished"].all() and set(m["vanished_at"]) == {pd.Timestamp("2026-11-09 09:30")}
    assert res["meta"]["open_jobs"] == 0 and by_cell(res["cov"]) == {("11-09", "1st", "EXTRUDER"): 400, ("11-09", "1st", "AUTO-TIE BALER"): 900}


# 3 ---------------------------------------------------------------------------

def test_pounds_entered_after_another_job_took_the_line_are_a_changeover_not_a_closure(tmp_path) -> None:
    """1st-shift Extruder job 901 (Mon) is succeeded by job 902 (Tue 6:00). Pounds entered on
    901 at 7:00 Tuesday fall on a shift 902 owns: a weekday, not a closure."""
    mon = job(901, "EXTRUDER (1ST SHIFT)", "2026-10-12", "6:00AM", 1000)
    snaps = [("2026-10-12T09:00:00", [mon]),
             ("2026-10-13T06:50:00", [job(901, "EXTRUDER (1ST SHIFT)", "2026-10-12", "6:00AM", 1000), job(902, "EXTRUDER (1ST SHIFT)", "2026-10-13", "6:00AM", 0)]),
             ("2026-10-13T07:00:00", [job(901, "EXTRUDER (1ST SHIFT)", "2026-10-12", "6:00AM", 1300), job(902, "EXTRUDER (1ST SHIFT)", "2026-10-13", "6:00AM", 200)])]
    res = run_model(tmp_path, write_api_dir(tmp_path, snaps))
    f = res["flags"]
    assert [(r.date.strftime("%m-%d"), r.shift, r.kind, int(r.lbs), int(r.job)) for r in f.itertuples()] == [("10-13", "1st", "changeover", 300, 901)]
    cells = by_cell(res["cov"])
    assert cells[("10-13", "1st", "EXTRUDER")] == 500                # 300 on the old job + 200 on the new one, both Tuesday 1st
    note = res["cov"].loc[(res["cov"]["job"] == 901) & (res["cov"]["Date"] == pd.Timestamp("2026-10-13")), "note"].iloc[0]
    assert "after another job took over the line" in note and "closure" not in note
    assert any("took over its line" in w for w in res["meta"]["warnings"])
    assert not any("closure" in w for w in res["meta"]["warnings"])


# 4 ---------------------------------------------------------------------------

def test_live_open_jobs_follow_the_last_good_poll_when_the_list_empties(tmp_path) -> None:
    snaps = [_two_jobs("2026-11-09T09:00:00", 100, 0), _two_jobs("2026-11-09T09:10:00", 400, 900)]
    polls = [{"ts": "2026-11-09T09:00:00", "ok": True, "changed": True, "monroe_open": 2, "open_lbs": 100.0},
             {"ts": "2026-11-09T09:10:00", "ok": True, "changed": True, "monroe_open": 2, "open_lbs": 1300.0},
             {"ts": "2026-11-09T09:20:00", "ok": True, "changed": True, "open_jobs": 0, "monroe_open": 0, "open_lbs": 0.0},
             {"ts": "2026-11-09T09:30:00", "ok": False, "changed": False, "error": "HTTPError: 500"}]
    api_dir = write_api_dir(tmp_path, snaps, polls=polls)
    L = live.build_live(now=pd.Timestamp("2026-11-09 09:35:00"), api_dir=api_dir)
    assert (L["open_jobs"], L["open_lbs"]) == (0, 0) and L["lbs_today"] == 1200
    # older poll logs without the count fall back to the latest snapshot
    plain = write_api_dir(tmp_path / "plain", snaps)
    assert live.open_now(live.load_snapshots(plain), live.load_polls(plain)) == (2, 1300)


# 5 ---------------------------------------------------------------------------

def test_live_day_is_the_clocks_day_not_the_poll_time(tmp_path) -> None:
    """A 3rd-shift job logs 600 lbs between 6:10 and 6:20 AM (grace): the clock credits it to
    yesterday's 3rd shift, so it is yesterday's production, not today's."""
    snaps = [("2026-11-10T05:50:00", [job(950, "GUILLOTINE (3RD SHIFT)", "2026-11-09", "10:00PM", 3000)]),
             ("2026-11-10T06:20:00", [job(950, "GUILLOTINE (3RD SHIFT)", "2026-11-09", "10:00PM", 3600)])]
    api_dir = write_api_dir(tmp_path, snaps, polls=["2026-11-10T05:50:00", "2026-11-10T06:00:00", "2026-11-10T06:10:00", "2026-11-10T06:20:00"])
    L = live.build_live(now=pd.Timestamp("2026-11-10 06:30:00"), api_dir=api_dir)
    assert L["day"] == "2026-11-10" and L["lbs_today"] == 0 and L["machines"] == []
    assert L["yesterday"]["lbs"] == 600 and L["yesterday"]["total"][-1] == [24 * 60, 600]     # pinned to the day's edge
    assert L["changes"][0]["s"] == "3rd" and not L["changes"][0]["off_shift"]


# 6 ---------------------------------------------------------------------------

def test_the_posting_is_the_jobs_final_change(tmp_path) -> None:
    """Snapshot 250 lbs at 13:20; the job is posted with 300 lbs and 2 bales, first seen 13:40:
    the last 50 lbs are a change in the 13:30–13:40 window."""
    snaps = [("2026-09-17T13:20:00", [job(2, "AUTO-TIE BALER (1ST SHIFT)", "2026-09-17", "1:15PM", 250, units=1)])]
    posted = [("2026-09-17T13:40:00", [job(2, "AUTO-TIE BALER (1ST SHIFT)", "2026-09-17", "1:15PM", 300, status="Posted", post="2026-09-17", units=2)]),
              ("2026-09-17T13:40:00", [job(3, "EXTRUDER (1ST SHIFT)", "2026-09-16", "7:00AM", 9000, status="Posted", post="2026-09-17")])]   # never seen open, older than polling
    api_dir = write_api_dir(tmp_path, snaps, polls=["2026-09-17T13:10:00", "2026-09-17T13:20:00", "2026-09-17T13:30:00", "2026-09-17T13:40:00"], posted=posted)
    ch = live.changes(live.load_snapshots(api_dir), live.load_polls(api_dir), live.load_posted(api_dir))
    assert [(r.job, int(r.lbs), int(r.units), r.t0.isoformat(), r.t1.isoformat()) for r in ch.itertuples()] == [
        (2, 250, 1, "2026-09-17T13:15:00", "2026-09-17T13:20:00"), (2, 50, 1, "2026-09-17T13:30:00", "2026-09-17T13:40:00")]
    L = live.build_live(now=pd.Timestamp("2026-09-17 13:45:00"), api_dir=api_dir)
    assert L["lbs_today"] == 300 and L["machines"][0]["units"] == 2
    assert live.load_posted(tmp_path / "nowhere").empty


# 7 ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw, clean", [
    ("HTTPError: HTTP Error 500: Internal Server Error", "HTTPError: HTTP Error 500: Internal Server Error"),
    ("CieTradeError: user someone@example.com may not call https://api.example.test/ListConvertingJobs?UserID=someone@example.com&Status=WORK",
     "CieTradeError: user ***@*** may not call https://api.example.test/ListConvertingJobs?***"),
    ("FileNotFoundError: cieTrade credentials not found. Create /home/runner/.config/walton/cietrade.json as {...}",
     "FileNotFoundError: cieTrade credentials not found. Create <path> as {...}"),
    ("KeyError: C:\\Users\\me\\cietrade.json is missing api_key", "KeyError: <path> is missing api_key"),
    ("boom Authorization: Bearer abc.def token=xyz", "boom Authorization: Bearer *** token=***"),
])
def test_stored_poll_errors_are_redacted(raw, clean) -> None:
    assert api.redact(raw) == clean
    assert len(api.redact("x" * 1000)) == 200


def test_poll_failure_record_never_carries_the_user_id(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(poll, "POLLS", tmp_path / "polls.jsonl")
    monkeypatch.setattr(poll, "POSTED", tmp_path / "posted.csv")
    monkeypatch.setattr(poll, "SNAPSHOTS", tmp_path / "snapshots")
    monkeypatch.setenv("CIETRADE_USER_ID", "someone@example.com")
    monkeypatch.setenv("CIETRADE_API_KEY", "k")

    def fetch(creds, **f):
        raise api.CieTradeError(f"user {creds['user_id']} not allowed at {creds['base_url']}/x?UserID={creds['user_id']}")
    r = poll.poll(fetch=fetch)
    stored = json.loads((tmp_path / "polls.jsonl").read_text().splitlines()[-1])["error"]
    assert "someone@example.com" not in r["error"] and "someone@example.com" not in stored and "UserID=" not in stored


# 8 ---------------------------------------------------------------------------

def test_snapshot_hash_compares_with_the_last_good_poll(tmp_path, monkeypatch) -> None:
    """ok → failed → ok with the same open list: no second snapshot."""
    monkeypatch.setattr(poll, "POLLS", tmp_path / "polls.jsonl")
    monkeypatch.setattr(poll, "POSTED", tmp_path / "posted.csv")
    monkeypatch.setattr(poll, "SNAPSHOTS", tmp_path / "snapshots")
    monkeypatch.setenv("CIETRADE_USER_ID", "u@example.com")
    monkeypatch.setenv("CIETRADE_API_KEY", "k")
    state = {"fail": False, "qty": 100.0}

    def fetch(creds, **f):
        if state["fail"]:
            raise ConnectionError("down")
        if f.get("Status") == "WORK":
            return [job(1, "EXTRUDER (2ND SHIFT)", "2026-09-14", "10:38AM", state["qty"])]
        return []
    assert poll.poll(fetch=fetch)["changed"]
    state["fail"] = True
    assert not poll.poll(fetch=fetch)["ok"]
    state["fail"] = False
    assert not poll.poll(fetch=fetch)["changed"]
    state["qty"] = 250.0
    assert poll.poll(fetch=fetch)["changed"]
    rows = pd.read_csv(next((tmp_path / "snapshots").glob("*.csv")))
    assert rows["Output Qty"].tolist() == [100.0, 250.0]
    assert poll.last_poll(ok_only=True)["open_hash"] == poll.last_poll()["open_hash"]
    (tmp_path / "polls.jsonl").write_text('{"ts": "2026-09-14T10:00:00", "ok": false}\nnot json\n')
    assert poll.last_poll(ok_only=True) is None and poll.last_poll() is None


# 9 ---------------------------------------------------------------------------

@pytest.mark.parametrize("name, tag, line", [
    ("EXTRUDER (1ST SHIFT)", "1st", "EXTRUDER"),
    ("Extruder (2nd shift)", "2nd", "Extruder"),
    ("AUTO-TIE BALER ( 3RD  SHIFT )", "3rd", "AUTO-TIE BALER"),
    ("GUILLOTINE(1st Shift)", "1st", "GUILLOTINE"),
    ("GUILLOTINE", None, "GUILLOTINE"),
    ("SHREDDER (4TH SHIFT)", None, "SHREDDER (4TH SHIFT)"),
    (None, None, ""),
])
def test_shift_tags_are_read_in_any_case_and_spacing(name, tag, line) -> None:
    assert shift_tag(name) == tag and strip_shift_tag(name) == line


def test_model_and_live_feed_share_the_tag_parser(tmp_path) -> None:
    snaps = [("2026-10-13T13:50:00", [job(7, "Extruder (2nd shift)", "2026-10-13", "7:00AM", 1000), job(8, "Auto-Tie Baler ( 1ST SHIFT )", "2026-10-13", "7:00AM", 0)]),
             ("2026-10-13T14:00:00", [job(7, "Extruder (2nd shift)", "2026-10-13", "7:00AM", 1400), job(8, "Auto-Tie Baler ( 1ST SHIFT )", "2026-10-13", "7:00AM", 50)])]
    api_dir = write_api_dir(tmp_path, snaps)
    s = live.load_snapshots(api_dir)
    assert dict(zip(s["job"], s["shift"])) == {7: "2nd", 8: "1st"} and set(s["machine"]) == {"EXTRUDER", "AUTO TIE BALER"}
    m = run_model(tmp_path, api_dir)["jobs"].set_index("Job No")
    assert m.at[7, "shift"] == "2nd" and m.at[7, "line"] == "Extruder" and m.at[7, "machine"] == "EXTRUDER"
    assert m.at[8, "shift"] == "1st" and m.at[8, "machine"] == "AUTO TIE BALER"
