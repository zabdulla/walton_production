"""Daily production per machine and shift from cieTrade converting jobs.

Observations come from three places, all in the manual export's column layout:
  * data/cietrade_exports/converting_<time>.csv — manual Converting Inquiry exports
    (the posted history since January and two hand-made open-jobs snapshots);
  * data/cietrade/posted.csv — every posting the API poller has seen;
  * data/cietrade/snapshots/<date>.csv — the open-jobs list every time it changed,
    stamped with the poll time (see cietrade_poll.py).
An open-jobs observation is a snapshot: the job's Output Qty at that instant, so
consecutive snapshots of one job bracket the output produced between them.

Attribution, per line (one cieTrade machine name, with or without a shift tag):
  1. Coverage — which shift-days a job owns — as validated against the hand-built
     workbooks (98.8% of Aug 3–21 shift-days to the pound): through Aug 21 the Job
     Date's shift; since Aug 24 the shifts between the job's creation and the next
     job's creation on that line (1st-shift jobs are opened after the shift, so they
     own the following days).
  2. A job with no snapshots spreads its posted output evenly over the shift-days it
     owns (one day = exact, several = averaged).
  3. A job with snapshots is a sequence of points: opened (0 lbs), each snapshot, the
     posting (final lbs). Each window between consecutive points carries its delta,
     split across the owned shift-days by hours of overlap with the shift's working
     hours (config.SHIFT_HOURS). A window overlapping no shift goes to the nearest
     owned shift-day. A shift-day whose value came from windows it had to itself is
     exact; one that shared a window is averaged.
  4. For a job still open: the shift-day in progress at the last snapshot is
     "partial" (output so far), later shift-days are "not yet posted". A shift that
     began before the last successful poll and has no job at all is idle, because a
     poll lists every open job.
  5. The clock checks the tag. A window short enough to be time-resolved
     (config.SHIFT_WINDOW_MAX_HOURS) is placed by its midpoint: within the tagged
     shift's hours, or within SHIFT_GRACE_MINUTES after them, it stays on the tag.
     Beyond that it is credited to the shift on the clock (the one that started at
     least a grace ago) and flagged as reassigned. A window on a weekend or closure
     day keeps its shift but gets that day's own row, flagged as weekend/closure, so
     it never inflates the nearest weekday; on a weekday shift another job on the line
     owns, the row is flagged as a changeover. All kinds are listed in ``flags``. A job
     that owns no shift-day at all (Saturday work) still lands where the clock puts it.
  4b. A job that leaves the open list without a posting (deleted in cieTrade) is
     ``vanished``: closed at the first snapshot or successful poll without it, no longer
     open, its last known output kept.
  6. A job with no shift tag (one job per machine, shift config.UNTAGGED) owns all
     three shifts of every day between its creation and the next untagged job on its
     line, and the clock alone places each window: the shift on at its midpoint, no
     grace, so nothing is ever "reassigned". Tagged and untagged jobs on one line can
     overlap (the changeover): each job's windows land where they belong and the
     shift-day's figure is their sum.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from config import (
    CIETRADE_DATA_DIR, CIETRADE_EXPORT_DIR, CIETRADE_POSTED_LOOKBACK_DAYS, CIETRADE_SITES, DEFAULT_AGGREGATED_DATA, SHIFT_GRACE_MINUTES,
    SHIFT_HOURS, SHIFT_REASSIGN, SHIFT_WINDOW_MAX_HOURS, UNTAGGED, canon_line, shift_tag, strip_shift_tag,
)

# cieTrade line -> series on the pilot page (the small lines share one)
MACHINE_MAP = {"AUTO-TIE BALER": "AUTO TIE BALER", "EXTRUDER": "EXTRUDER", "GUILLOTINE": "GUILLOTINE",
               "GREEN MAX (NEW)": "GREEN MAX DENSIFIER (NEW)", "GREEN MAX DENSIFIER": "GREEN MAX DENSIFIER (NEW)",
               "SHREDDER": "SHREDDER+GRINDER",
               "SHREDDER/GRINDER": "SHREDDER+GRINDER", "SMALL GRINDER": "SHREDDER+GRINDER",
               "AVANGARD (OLD)": "OTHER LINES", "BALER2": "OTHER LINES", "BALER 2": "OTHER LINES",
               "BALER1": "OTHER LINES", "BALER 1": "OTHER LINES"}
_MACHINE_CANON = {canon_line(k): v for k, v in MACHINE_MAP.items()}
MID = {k: (a + b) / 2 for k, (a, b) in SHIFT_HOURS.items()}   # coverage midpoint of each shift (validation unchanged)
WORKDAYS = {0, 1, 2, 3, 4}
REGIME_CHANGE = pd.Timestamp("2026-08-24")
CALENDAR_CLOSURES = ["2026-09-07", "2026-11-26", "2026-11-27", "2026-12-24", "2026-12-25", "2027-01-01"]
ACTIVE_WINDOW = 10          # working days without a job before a line stops reading as "awaiting"
VALIDATION = (pd.Timestamp("2026-08-03"), pd.Timestamp("2026-08-21"))
EXPORT_DATE_FMT = "%m/%d/%Y %I:%M:%S %p"
HOUR = pd.Timedelta(hours=1)
FAR = pd.Timestamp("2100-01-01")
LOG = logging.getLogger("cietrade_model")
MODE_RANK = {"not yet posted": 4, "partial": 3, "spread": 2, "exact": 1, "no open job": 0}
GRACE = pd.Timedelta(minutes=SHIFT_GRACE_MINUTES)


def is_tag(tag: object) -> bool:
    """True for a real shift tag ("1st", "2nd", "3rd"); False for an untagged job's shift."""
    return isinstance(tag, str) and tag in SHIFT_HOURS


def shift_at(t: pd.Timestamp) -> tuple[pd.Timestamp, str]:
    """(production date, shift) whose working hours contain ``t`` (3rd shift belongs to the day it started)."""
    t = pd.Timestamp(t)
    h = t.hour + t.minute / 60 + t.second / 3600
    for s, (a, b) in SHIFT_HOURS.items():
        if a <= h < b:
            return t.normalize(), s
        if a <= h + 24 < b:
            return t.normalize() - pd.Timedelta(days=1), s
    raise ValueError(f"no shift covers {t}")                  # SHIFT_HOURS must tile the day


def classify_window(t0: pd.Timestamp, t1: pd.Timestamp, tag: str, grace: pd.Timedelta = GRACE,
                    max_hours: float = SHIFT_WINDOW_MAX_HOURS) -> dict:
    """Where a change window belongs: {"kind": "on"|"off"|"unresolved", "date", "shift"}.

    "on": the tagged shift was on the clock at the window's midpoint, or had ended less
    than ``grace`` earlier (late logging). "off": another shift was on the clock for
    longer than the grace; ``shift`` is that shift. "unresolved": the window is too
    long to place (a polling gap); the caller splits it by overlap as before.

    An untagged job (``tag`` is not a shift) is always "on" the shift the clock shows at
    the midpoint, with no grace; unresolved, its ``shift`` is the clock's best guess."""
    t0, t1 = pd.Timestamp(t0), pd.Timestamp(t1)
    mid = t0 + (t1 - t0) / 2
    if t1 - t0 > pd.Timedelta(hours=max_hours):
        return {"kind": "unresolved", "date": None, "shift": tag if is_tag(tag) else shift_at(mid)[1]}
    d_now, s_now = shift_at(mid)
    if not is_tag(tag):
        return {"kind": "on", "date": d_now, "shift": s_now}
    d_prev, s_prev = shift_at(mid - grace)
    if tag == s_now:
        return {"kind": "on", "date": d_now, "shift": tag}
    if tag == s_prev:
        return {"kind": "on", "date": d_prev, "shift": tag}
    return {"kind": "off", "date": d_prev, "shift": s_prev}


# ---------------------------------------------------------------------------
# Observations
# ---------------------------------------------------------------------------

def export_time_of(path: Path) -> pd.Timestamp:
    return pd.Timestamp(datetime.strptime(path.stem[len("converting_"):][:19], "%Y-%m-%dT%H-%M-%S"))


def _parse_dates(s: pd.Series) -> pd.Series:
    """Manual exports say '8/24/2026 12:00:00 AM'; the API says '2026-08-24'."""
    s = s.astype(str).str.strip().replace({"nan": "", "None": "", "NaT": ""})
    out = pd.to_datetime(s, format=EXPORT_DATE_FMT, errors="coerce")
    rest = out.isna() & (s != "")
    if rest.any():
        out.loc[rest] = pd.to_datetime(s[rest], format="ISO8601", errors="coerce")
    return out


def read_export_csv(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    df = df.loc[:, ~df.columns.str.startswith("Unnamed")]
    for c in df.select_dtypes("object"):
        df[c] = df[c].astype(str).str.strip().replace({"nan": ""})
    df["Job Date"] = _parse_dates(df["Job Date"])
    df["Post Date"] = _parse_dates(df["Post Date"])
    df["Output Qty"] = pd.to_numeric(df["Output Qty"].astype(str).str.replace(",", ""), errors="coerce").fillna(0.0)
    units = df["Output Units"] if "Output Units" in df.columns else pd.Series(0, index=df.index)
    df["Output Units"] = pd.to_numeric(units.astype(str).str.replace(",", ""), errors="coerce").fillna(0.0)   # bales, where the job counts them
    df["Job No"] = pd.to_numeric(df["Job No"], errors="coerce").astype("Int64")
    return df.dropna(subset=["Job No"]).astype({"Job No": int})


def load_observations(export_dir: Path = CIETRADE_EXPORT_DIR, api_dir: Path = CIETRADE_DATA_DIR) -> pd.DataFrame:
    """Every observation of every job, with the moment it was observed."""
    frames = []
    for f in sorted(export_dir.glob("converting_*.csv")):
        df = read_export_csv(f)
        df["export_ts"] = export_time_of(f)
        df["export_file"] = f.name
        frames.append(df)
    posted = api_dir / "posted.csv"
    if posted.exists():
        df = read_export_csv(posted)
        df["export_ts"] = pd.to_datetime(df["Last Seen"])
        df["export_file"] = "api posted"
        frames.append(df)
    for f in sorted((api_dir / "snapshots").glob("*.csv")):
        df = read_export_csv(f)
        df["export_ts"] = pd.to_datetime(df["Snapshot"])
        df["export_file"] = "api " + df["Snapshot"].astype(str)
        frames.append(df)
    if not frames:
        raise SystemExit(f"no cieTrade observations under {export_dir} or {api_dir}")
    raw = pd.concat(frames, ignore_index=True)
    raw["posted"] = raw["Status"].eq("Posted")
    raw["api"] = raw["export_file"].str.startswith("api")
    return raw


def load_polls(api_dir: Path = CIETRADE_DATA_DIR) -> pd.DataFrame:
    path = api_dir / "polls.jsonl"
    if not path.exists():
        return pd.DataFrame(columns=["ts", "ok", "changed"])
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    df = pd.DataFrame(rows)
    df["ts"] = pd.to_datetime(df["ts"])
    return df


# ---------------------------------------------------------------------------
# Jobs, coverage, attribution
# ---------------------------------------------------------------------------

def _tod(s: pd.Series) -> pd.Series:
    t = pd.to_datetime(s.replace({"": None}), format="%I:%M%p", errors="coerce")
    return pd.to_timedelta(t.dt.hour * 60 + t.dt.minute, unit="m")


def job_master(raw: pd.DataFrame, sites: set = CIETRADE_SITES, machine_map: dict | None = None,
               polls: pd.DataFrame | None = None) -> tuple[pd.DataFrame, list[str]]:
    """One row per site job: its latest observation (a posted observation always wins).

    ``machine_map`` (cieTrade line -> series) replaces MACHINE_MAP for another site, whose
    line names mean other machines (PRN Southeast's "BALER").

    A job that left the open list without a posting (deleted or moved in cieTrade) is
    ``vanished``: closed at the first snapshot, or successful poll (``polls``), that no
    longer shows it. Its last known output stays where the clock put it."""
    canon = _MACHINE_CANON if machine_map is None else {canon_line(k): v for k, v in machine_map.items()}
    warnings: list[str] = []
    obs = raw[raw["Warehouse"].isin(sites)].sort_values(["Job No", "export_ts"])
    latest = obs.groupby("Job No").tail(1)
    posted_obs = obs[obs["posted"]]
    # a posting edited after the fact: quantity differs between two posted observations
    q = posted_obs.groupby("Job No")["Output Qty"].agg(["min", "max"])
    edited = q[(q["max"] - q["min"]) > 0.5]
    for j, r in edited.iterrows():
        warnings.append(f"posted job {j} changed quantity after posting ({r['min']:,.0f} -> {r['max']:,.0f} lbs); the latest value is used")
    posted = posted_obs.groupby("Job No").tail(1)
    m = pd.concat([posted, latest[~latest["Job No"].isin(posted["Job No"])]]).copy()
    m["line"] = m["Machine"].map(strip_shift_tag)
    m["machine"] = m["line"].map(lambda s: canon.get(canon_line(s)))
    m["shift"] = m["Machine"].map(shift_tag).fillna(UNTAGGED)
    unmapped = sorted(m.loc[m["machine"].isna(), "Machine"].unique())
    if unmapped:
        warnings.append("ignored (no machine mapping): " + ", ".join(unmapped))
    m = m.dropna(subset=["machine"])
    m["start_dt"] = m["Job Date"] + _tod(m["Start-Time"]).fillna(pd.Timedelta(0))
    m["old_regime"] = m["Job Date"] < REGIME_CHANGE
    m = m.sort_values(["line", "shift", "start_dt", "Job No"]).reset_index(drop=True)
    m["next_start"] = m.groupby(["line", "shift"])["start_dt"].shift(-1)
    recent = m[~m["old_regime"]]
    usual_min = recent.groupby(["line", "shift"])["start_dt"].apply(lambda s: (s.dt.hour * 60 + s.dt.minute).median())
    usual = pd.Series([usual_min.get((ln, sh), 350.0) for ln, sh in zip(m["line"], m["shift"])], index=m.index)
    m["closed_at"] = m["next_start"].fillna(m["Post Date"] + pd.to_timedelta(usual, unit="m"))  # NaT: open, no successor
    m["vanished"] = False
    m["vanished_at"] = pd.NaT
    gone_at = vanished_jobs(raw, m, polls)
    if gone_at:
        gone = m["Job No"].isin(gone_at)
        m.loc[gone, "vanished"] = True
        m.loc[gone, "vanished_at"] = m.loc[gone, "Job No"].map(gone_at)
        m["closed_at"] = m["closed_at"].fillna(m["vanished_at"])
        warnings.append(f"{int(gone.sum())} job(s) left cieTrade's open list without a posting (deleted or moved?): "
                        + ", ".join(f"{j} ({r['line']}, {r['Output Qty']:,.0f} lbs)" for j, r in m[gone].set_index("Job No").iterrows())
                        + "; their last known output is kept and they no longer count as open")
    return m, warnings


def vanished_jobs(raw: pd.DataFrame, m: pd.DataFrame, polls: pd.DataFrame | None = None) -> dict:
    """Job No -> when it was first missing, for every unposted job absent from the latest
    full open-jobs snapshot. An empty open list writes no snapshot rows, so a later
    successful poll that counted no open jobs also empties the list."""
    snaps = raw[raw["api"] & ~raw["posted"]]
    if snaps.empty:
        return {}
    times = sorted(pd.Timestamp(t) for t in snaps["export_ts"].unique())
    last_ts = times[-1]
    present = set(snaps.loc[snaps["export_ts"] == last_ts, "Job No"])
    if polls is not None and len(polls) and "open_jobs" in polls.columns:
        empty = polls[polls["ok"].astype(bool) & (polls["ts"] > last_ts) & (polls["open_jobs"].fillna(-1) == 0)]
        if len(empty):
            present, last_ts = set(), empty["ts"].min()
            times.append(last_ts)
    out = {}
    for j, last_seen in zip(m.loc[~m["posted"], "Job No"], m.loc[~m["posted"], "export_ts"]):
        if j not in present:
            out[j] = next((t for t in times if t > last_seen), last_ts)
    return out


def closures(m: pd.DataFrame) -> set:
    opened = set(m["Job Date"].dt.normalize())
    c = {d for d in pd.date_range(m["Job Date"].min(), REGIME_CHANGE - pd.Timedelta(days=1), freq="D")
         if d.weekday() in WORKDAYS and d not in opened}
    return c | {pd.Timestamp(x) for x in CALENDAR_CLOSURES}


def snapshot_points(raw: pd.DataFrame, m: pd.DataFrame) -> pd.DataFrame:
    s = raw[~raw["posted"] & raw["Job No"].isin(m["Job No"])]
    return s[["Job No", "export_ts", "export_file", "Output Qty", "Output Units"]].sort_values(["Job No", "export_ts"]).reset_index(drop=True)


def coverage(m: pd.DataFrame, closed_days: set, horizon: pd.Timestamp, last_seen: pd.Timestamp | None = None) -> pd.DataFrame:
    """Which job owns each shift-day of each line.

    A tagged job owns its shift's days; an untagged job (shift UNTAGGED) owns all
    three shifts of each day. ``last_seen`` is the last moment the full open-jobs
    list was known (last successful poll or open-jobs export): a shift that started
    before it and has no job is idle, not awaiting."""
    rows = []
    for (line, tag), jobs in m.groupby(["line", "shift"]):
        jobs = jobs.sort_values("start_dt")
        shifts = list(SHIFT_HOURS) if tag == UNTAGGED else [tag]
        machine = jobs["machine"].iloc[0]
        last_activity = max(jobs["Job Date"].max(), jobs["Post Date"].max()) if jobs["Post Date"].notna().any() else jobs["Job Date"].max()
        line_active = np.busday_count(jobs["Job Date"].max().date(), horizon.date()) <= ACTIVE_WINDOW
        closed_at = jobs["closed_at"].fillna(FAR)
        post = jobs["Post Date"].fillna(FAR)
        for d in pd.date_range(jobs["Job Date"].min(), horizon, freq="D"):
            if d.weekday() not in WORKDAYS or d in closed_days:
                continue
            for shift in shifts:
                mid = d + pd.Timedelta(hours=MID[shift])
                by_date = (jobs["Job Date"] <= d) & (d < post)                 # daily era: the Job Date's shift
                by_time = (jobs["start_dt"] <= mid) & (mid < closed_at)         # multi-day era: creation-time partition
                cand = jobs[(jobs["old_regime"] & by_date) | (~jobs["old_regime"] & by_time)]
                if cand.empty:
                    unseen = last_seen is None or d + pd.Timedelta(hours=SHIFT_HOURS[shift][0]) > last_seen
                    mode = "not yet posted" if (line_active and d >= last_activity and unseen) else "no open job"
                    rows.append(dict(Date=d, Shift=shift, line=line, Machine=machine, job=np.nan, mode=mode))
                else:
                    rows.append(dict(Date=d, Shift=shift, line=line, Machine=machine, job=int(cand.iloc[-1]["Job No"]), mode=""))
    return pd.DataFrame(rows, columns=["Date", "Shift", "line", "Machine", "job", "mode"])


def attribute(m: pd.DataFrame, cov: pd.DataFrame, points: pd.DataFrame, reassign: bool = SHIFT_REASSIGN,
              closed_days: set | None = None, polls: pd.DataFrame | None = None) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Fill lbs/mode per owned shift-day; return (coverage rows, windows log, flags).

    ``units`` (cieTrade's Output Units: bales on a baler) rides along with the pounds:
    every window's unit delta lands on the same shift-day as its pounds, so a spread
    job's units are fractional, like its pounds.

    A window between two API snapshots is narrowed to start at the last successful
    poll before the change (``polls``), so its clock position is one polling interval
    wide. A time-resolved window (classify_window) that lands off its tagged shift, or
    on a weekend/closure day, gets a row of its own on that (date, shift) and a flag;
    with ``reassign`` off it stays on the tag and is only flagged. A window on a (date,
    shift) the job does not own is "weekend" or "closure" work by the calendar, otherwise
    a "changeover" (another job on the line owned that shift). A job that owns no
    shift-day at all (opened and finished on a Saturday) still lands where the clock
    puts it."""
    ok_polls = (polls.loc[polls["ok"].astype(bool), "ts"].sort_values().to_numpy()
                if polls is not None and len(polls) else np.array([], dtype="datetime64[ns]"))
    cov = cov.copy()
    cov["lbs"] = np.nan
    cov["units"] = np.nan
    cov["src"] = "job"
    cov["note"] = ""
    closed_days = closed_days or set()
    by_job = m.set_index("Job No")
    is_open = ~by_job["posted"] & ~by_job["vanished"]

    def off_kind(d: pd.Timestamp) -> str:
        return "weekend" if d.weekday() >= 5 else ("closure" if d in closed_days else "changeover")

    n_days = cov.dropna(subset=["job"]).groupby("job").size()
    snap_jobs = set(points["Job No"])
    plain = cov["job"].notna() & ~cov["job"].isin(snap_jobs)
    cov.loc[plain, "lbs"] = cov.loc[plain, "job"].map(by_job["Output Qty"]) / cov.loc[plain, "job"].map(n_days)
    cov.loc[plain, "units"] = cov.loc[plain, "job"].map(by_job["Output Units"]) / cov.loc[plain, "job"].map(n_days)
    cov.loc[plain, "mode"] = np.where(cov.loc[plain, "job"].map(n_days) == 1, "exact", "spread")

    windows = []
    extras: dict = {}            # (job, date, shift, kind) -> dict(lbs, n, t0, t1, from_shift)
    for j, pts in points.groupby("Job No"):
        job = by_job.loc[j]
        idx = list(cov.index[cov["job"] == j])
        owned = {(cov.at[i, "Date"], cov.at[i, "Shift"]): i for i in idx}
        seq = [(job["start_dt"], 0.0, "opened", 0.0)]
        seq += [(t, float(q), f, float(u)) for t, q, f, u in zip(pts["export_ts"], pts["Output Qty"], pts["export_file"], pts["Output Units"])]
        if job["posted"]:
            t_end = seq[-1][0] + pd.Timedelta(minutes=1)
            if pd.notna(job["closed_at"]):
                t_end = max(job["closed_at"], t_end)
            seq.append((t_end, float(job["Output Qty"]), "posted", float(job["Output Units"])))
        t_last = seq[-1][0]
        span = {i: (cov.at[i, "Date"] + pd.Timedelta(hours=SHIFT_HOURS[cov.at[i, "Shift"]][0]),
                    cov.at[i, "Date"] + pd.Timedelta(hours=SHIFT_HOURS[cov.at[i, "Shift"]][1])) for i in idx}
        lbs = {i: 0.0 for i in idx}
        units = {i: 0.0 for i in idx}
        solo = {i: True for i in idx}
        for (t0, q0, f0, u0), (t1, q1, f1, u1) in zip(seq, seq[1:]):
            delta = q1 - q0
            du = u1 - u0
            shares: dict = {}
            kind, target = "", None
            t0c = t0
            if str(f1).startswith("api") and len(ok_polls):
                before = ok_polls[ok_polls < pd.Timestamp(t1).to_datetime64()]
                if len(before):
                    t0c = max(t0, pd.Timestamp(before[-1]))
            cls = classify_window(t0c, t1, job["shift"]) if f1 != "posted" else {"kind": "unresolved"}
            if cls["kind"] != "unresolved":
                key = (cls["date"], cls["shift"])
                if cls["kind"] == "on" and key in owned:
                    shares = {owned[key]: 1.0}
                else:
                    kind = "reassigned" if cls["kind"] == "off" else off_kind(cls["date"])
                    if reassign:
                        target = (int(j), cls["date"], cls["shift"], kind)
                    elif cls["kind"] == "on":
                        target = (int(j), cls["date"], cls["shift"], kind)      # weekend rows are always split out
                    else:
                        near = min(idx, key=lambda i: abs(span[i][0] - cls["date"])) if idx else None   # same date on the tag's own days
                        for i in idx:
                            if cov.at[i, "Date"] == cls["date"]:
                                near = i
                        shares = {near: 1.0} if near is not None else {}
                        if near is None:
                            target = (int(j), cls["date"], job["shift"] if is_tag(job["shift"]) else cls["shift"], kind)
            if not shares and target is None and idx:
                ov = {i: max(0.0, (min(t1, e) - max(t0, s)) / HOUR) for i, (s, e) in span.items()}
                tot = sum(ov.values())
                if tot > 0:
                    shares = {i: v / tot for i, v in ov.items() if v > 0}
                else:
                    mid_w = t0 + (t1 - t0) / 2
                    pool = [i for i in idx if span[i][0] <= t1] or idx
                    near = min(pool, key=lambda i: abs((span[i][0] + (span[i][1] - span[i][0]) / 2) - mid_w))
                    shares = {near: 1.0}
            elif not shares and target is None:
                # the job owns no shift-day (weekend or closure work, or a line another job took
                # over) and the window is unresolved: the clock at its start, the last moment the
                # job was seen unposted, says where its pounds go
                d_fb, s_fb = shift_at(t0c)
                target = (int(j), d_fb, s_fb, off_kind(d_fb))
            if target is not None and abs(delta) > 0:
                x = extras.setdefault(target, dict(lbs=0.0, units=0.0, n=0, t0=t0c, t1=t1, from_shift=job["shift"], line=job["line"], machine=job["machine"]))
                x["lbs"] += delta; x["units"] += du; x["n"] += 1; x["t0"] = min(x["t0"], t0c); x["t1"] = max(x["t1"], t1)
            elif target is not None and du and idx:
                # a count corrected with no pounds: no row of its own, so it joins the job's nearest day
                near_u = min(idx, key=lambda i: abs(cov.at[i, "Date"] - target[1]))
                units[near_u] += du
            for i, sh in shares.items():
                lbs[i] += delta * sh
                units[i] += du * sh
                if len(shares) > 1:
                    solo[i] = False
            if abs(delta) > 0 or f1 == "posted":
                if target is not None:
                    days_lab = target[1].strftime("%a %b %d") + f" {target[2]}"
                else:
                    days_lab = ", ".join(cov.at[i, "Date"].strftime("%a %b %d") for i in sorted(shares, key=lambda i: cov.at[i, "Date"]))
                w_shift = job["shift"] if is_tag(job["shift"]) else cls.get("shift", UNTAGGED)   # untagged: where the clock put it
                windows.append(dict(job=int(j), line=job["line"], machine=job["machine"], shift=w_shift, t0=t0, t1=t1,
                                    lbs=delta, correction=bool(delta < 0), from_file=f0, to_file=f1, days=days_lab, kind=kind))
        for i in idx:
            s_, e_ = span[i]
            cov.at[i, "src"] = "snap"
            if is_open[j] and s_ > t_last:
                cov.at[i, "mode"], cov.at[i, "lbs"], cov.at[i, "units"] = "not yet posted", np.nan, np.nan
            elif is_open[j] and s_ <= t_last < e_:
                cov.at[i, "mode"], cov.at[i, "lbs"], cov.at[i, "units"] = "partial", lbs[i], units[i]
            else:
                cov.at[i, "mode"], cov.at[i, "lbs"], cov.at[i, "units"] = ("exact" if solo[i] else "spread"), lbs[i], units[i]

    # rows the clock created: off-shift entries, weekend and closure work
    flags, extra_rows = [], []
    for (j, d, sh, kind), x in sorted(extras.items(), key=lambda kv: (kv[0][1], kv[0][2], kv[0][0])):
        job = by_job.loc[j]
        when = f"{x['t0']:%-I:%M %p}–{x['t1']:%-I:%M %p}" if x["n"] > 1 or x["t1"] - x["t0"] > pd.Timedelta(minutes=15) else f"{x['t1']:%-I:%M %p}"
        if kind == "reassigned":
            note = f"cieTrade: {x['lbs']:,.0f} lbs entered on the {x['from_shift']}-shift job {j} at {when}, during {sh} shift hours"
            src_i = next((i for i in cov.index[cov['job'] == j] if cov.at[i, 'Date'] == d), None)
            if src_i is not None:
                cov.at[src_i, "note"] = (cov.at[src_i, "note"] + "; " if cov.at[src_i, "note"] else "") + f"cieTrade: {x['lbs']:,.0f} lbs entered at {when} counted on the {sh} shift"
        elif kind == "changeover":
            note = f"cieTrade: {x['lbs']:,.0f} lbs entered on job {j} at {when}, after another job took over the line"
        else:
            note = f"cieTrade: {kind} work on {d:%a %b %-d} ({when}), no End of Shift report expected"
        s0 = d + pd.Timedelta(hours=SHIFT_HOURS[sh][0]); e0 = d + pd.Timedelta(hours=SHIFT_HOURS[sh][1])
        last_seen = points.loc[points["Job No"] == j, "export_ts"].max()
        mode = "partial" if (is_open[j] and s0 <= last_seen < e0) else "exact"
        extra_rows.append(dict(Date=d, Shift=sh, line=job["line"], Machine=job["machine"], job=int(j), mode=mode, lbs=x["lbs"], units=x["units"], src="snap", note=note))
        flags.append(dict(date=d, shift=sh, from_shift=x["from_shift"] if kind == "reassigned" else sh, kind=kind, line=job["line"],
                          machine=job["machine"], job=int(j), lbs=float(x["lbs"]), windows=int(x["n"]), first=x["t0"], last=x["t1"]))
    if extra_rows:
        cov = pd.concat([cov, pd.DataFrame(extra_rows)], ignore_index=True)

    # jobs that own no shift-day: pin to the Job Date (their latest known output)
    orphans = set(m["Job No"]) - set(cov["job"].dropna().astype(int))
    extra = []
    for j in sorted(orphans):
        r = by_job.loc[j]
        extra.append(dict(Date=r["Job Date"], Shift=r["shift"] if is_tag(r["shift"]) else shift_at(r["start_dt"])[1],
                          line=r["line"], Machine=r["machine"], job=int(j),
                          mode="exact", lbs=float(r["Output Qty"]), units=float(r["Output Units"]), src="snap" if j in snap_jobs else "job", note=""))
    if extra:
        cov = pd.concat([cov, pd.DataFrame(extra)], ignore_index=True)
    known = by_job["Output Qty"].sum()
    if abs(cov["lbs"].sum() - known) > 1e-6:                                  # every known pound should land somewhere
        LOG.warning("attribution lost pounds: %.1f placed of %.1f known", cov["lbs"].sum(), known)
    cov["n_days"] = cov["job"].map(cov.dropna(subset=["job"]).groupby("job").size())
    win_cols = ["job", "line", "machine", "shift", "t0", "t1", "lbs", "correction", "from_file", "to_file", "days", "kind"]
    flag_cols = ["date", "shift", "from_shift", "kind", "line", "machine", "job", "lbs", "windows", "first", "last"]
    return cov, pd.DataFrame(windows, columns=win_cols), pd.DataFrame(flags, columns=flag_cols)


def to_cells(cov: pd.DataFrame) -> pd.DataFrame:
    """Collapse lines onto the pilot page's series (shredder + grinder become one)."""
    def one(g: pd.DataFrame) -> pd.Series:
        live = g[g["mode"] != "no open job"]
        if live.empty:
            return pd.Series(dict(lbs=np.nan, mode="no open job", job=None, n=None, src="job"))
        mode = live["mode"].map(MODE_RANK).max()
        jobs = sorted(int(x) for x in live["job"].dropna().unique())
        return pd.Series(dict(lbs=live["lbs"].sum(min_count=1), mode={v: k for k, v in MODE_RANK.items()}[mode],
                              job=(jobs[0] if len(jobs) == 1 else "+".join(map(str, jobs))) if jobs else None,
                              n=(int(live["n_days"].max()) if live["n_days"].notna().any() else None),
                              src="snap" if (live["src"] == "snap").any() else "job"))
    cells = cov.groupby(["Date", "Shift", "Machine"]).apply(one, include_groups=False).reset_index()
    return cells.sort_values(["Date", "Shift", "Machine"]).reset_index(drop=True)


def validate(cells: pd.DataFrame, aggregate: Path = DEFAULT_AGGREGATED_DATA) -> dict:
    """Shift-day match against the last hand-built workbooks (Guillotine: rolls in = slabs out)."""
    lo, hi = VALIDATION
    agg = pd.read_excel(aggregate, usecols=["Date", "Shift", "Machine_Name", "Actual_Input", "Actual_Output"])
    agg["Date"] = pd.to_datetime(agg["Date"])
    w = agg[(agg["Date"] >= lo) & (agg["Date"] <= hi)].copy()
    w["truth"] = np.where(w["Machine_Name"] == "GUILLOTINE", w["Actual_Input"], w["Actual_Output"])
    w["Machine"] = w["Machine_Name"].replace({"SHREDDER": "SHREDDER+GRINDER", "GRINDER": "SHREDDER+GRINDER", "SMALL GRINDER": "SHREDDER+GRINDER"})
    w = w[w["Machine"].isin({"AUTO TIE BALER", "EXTRUDER", "GUILLOTINE", "GREEN MAX DENSIFIER (NEW)", "SHREDDER+GRINDER"})]
    truth = w.groupby(["Date", "Shift", "Machine"], as_index=False)["truth"].sum()
    est = cells[(cells["Date"] >= lo) & (cells["Date"] <= hi) & cells["lbs"].notna() & cells["Machine"].isin(set(truth["Machine"]))]
    est = est.groupby(["Date", "Shift", "Machine"], as_index=False)["lbs"].sum()
    mm = est.merge(truth, how="outer").fillna(0)
    bad = mm[(mm["lbs"] - mm["truth"]).abs() > 1]
    return dict(pct_exact=round((len(mm) - len(bad)) / len(mm) * 100, 1), cells=len(mm), bad=bad,
                missing_job_lbs=int(round(bad.loc[bad["lbs"] == 0, "truth"].sum())),
                plant_est=float(mm["lbs"].sum()), plant_truth=float(mm["truth"].sum()))


# ---------------------------------------------------------------------------
# Log of what was observed when
# ---------------------------------------------------------------------------

def export_log(raw: pd.DataFrame, windows: pd.DataFrame, polls: pd.DataFrame, sites: set = CIETRADE_SITES) -> list[dict]:
    """One entry per manual export, plus one entry per day of API polling."""
    entries: list[dict] = []
    seen_posted: set = set()
    prev_snap = None
    site = raw[raw["Warehouse"].isin(sites)]
    manual = site[~site["api"]].groupby("export_file").agg(ts=("export_ts", "first"), posted=("posted", "all")).sort_values("ts")
    for f, r in manual.iterrows():
        rows = site[site["export_file"] == f]
        e = dict(file=f, ts=r["ts"].isoformat(), kind="posted" if r["posted"] else "in-process", jobs=int(rows["Job No"].nunique()))
        if r["posted"]:
            new = set(rows["Job No"]) - seen_posted
            e["new_posted"], e["new_posted_lbs"] = len(new), float(rows.loc[rows["Job No"].isin(new), "Output Qty"].sum())
            seen_posted |= set(rows["Job No"])
        else:
            w = windows[windows["to_file"] == f]
            e.update(prev_ts=prev_snap.isoformat() if prev_snap is not None else None,
                     hours_since=float((r["ts"] - prev_snap) / HOUR) if prev_snap is not None else None,
                     open_lbs=float(rows["Output Qty"].sum()), delta_total=float(w["lbs"].sum()),
                     lines=_lines(w), unchanged=int(rows["Job No"].nunique() - w["job"].nunique()))
            prev_snap = r["ts"]
        entries.append(e)
    # API activity, rolled up per calendar day
    api_snaps = site[site["api"] & ~site["posted"]]
    api_posted = raw[(raw["export_file"] == "api posted") & raw["Warehouse"].isin(sites)]
    days = set(api_snaps["export_ts"].dt.normalize())
    if len(polls):
        days |= set(polls["ts"].dt.normalize())
    if len(api_posted) and "First Seen" in api_posted:
        days |= set(pd.to_datetime(api_posted["First Seen"]).dt.normalize())
    for day in sorted(days):
        p = polls[polls["ts"].dt.normalize() == day] if len(polls) else polls
        snaps = api_snaps[api_snaps["export_ts"].dt.normalize() == day]
        w = windows[windows["to_file"].str.startswith("api " + day.strftime("%Y-%m-%d"))] if len(windows) else windows
        # postings first seen that day, excluding the one-off backfill of old postings
        posted_day = api_posted[(pd.to_datetime(api_posted["First Seen"]).dt.normalize() == day)
                                & (api_posted["Post Date"] >= day - pd.Timedelta(days=CIETRADE_POSTED_LOOKBACK_DAYS))] if len(api_posted) else api_posted
        e = dict(file=f"api {day:%Y-%m-%d}", ts=(p["ts"].min() if len(p) else snaps["export_ts"].min()).isoformat(), kind="api-day",
                 polls=int(len(p)), failed=int((~p["ok"]).sum()) if len(p) else 0, changes=int(snaps["export_ts"].nunique()),
                 last_poll=(p.loc[p["ok"], "ts"].max().isoformat() if len(p) and p["ok"].any() else None),
                 jobs=int(snaps["Job No"].nunique()), delta_total=float(w["lbs"].sum()), lines=_lines(w),
                 new_posted=int(posted_day["Job No"].nunique()), new_posted_lbs=float(posted_day["Output Qty"].sum()))
        entries.append(e)
    entries.sort(key=lambda e: e["ts"])
    return entries


def _lines(w: pd.DataFrame) -> list[dict]:
    if w is None or not len(w):
        return []
    g = w.groupby(["machine", "shift", "job"], as_index=False).agg(lbs=("lbs", "sum"), t0=("t0", "min"), t1=("t1", "max"),
                                                                    n=("lbs", "size"), correction=("correction", "any"))
    g = g[g["lbs"].abs() > 0].sort_values(["shift", "machine"])
    return [dict(m=r["machine"], s=r["shift"], job=int(r["job"]), lbs=float(r["lbs"]), t0=r["t0"].isoformat(), t1=r["t1"].isoformat(),
                 windows=int(r["n"]), correction=bool(r["correction"])) for _, r in g.iterrows()]


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def run(export_dir: Path = CIETRADE_EXPORT_DIR, api_dir: Path = CIETRADE_DATA_DIR,
        aggregate: Path | None = DEFAULT_AGGREGATED_DATA, verbose: bool = True,
        sites: set = CIETRADE_SITES, machine_map: dict | None = None,
        raw: pd.DataFrame | None = None, polls: pd.DataFrame | None = None) -> dict:
    """``sites`` and ``machine_map`` run the same attribution for another warehouse
    (PRN Southeast); pass ``aggregate=None`` there, the workbook validation is Monroe's,
    and the first run's ``raw`` and ``polls`` to skip reading the files again."""
    raw = load_observations(export_dir, api_dir) if raw is None else raw     # a second site reuses the first run's read
    polls = load_polls(api_dir) if polls is None else polls
    m, warnings = job_master(raw, sites, machine_map, polls)
    if m.empty:
        raise ValueError(f"no cieTrade jobs for {sorted(sites)}")
    closed_days = closures(m)
    pts = snapshot_points(raw, m)
    last_poll = polls.loc[polls["ok"], "ts"].max() if len(polls) and polls["ok"].any() else None
    last_snap = pts["export_ts"].max() if len(pts) else None
    last_seen = max(t for t in (last_poll, last_snap) if t is not None) if (last_poll is not None or last_snap is not None) else None
    horizon = max(t for t in [raw["export_ts"].max().normalize(), m["Post Date"].max(), last_seen.normalize() if last_seen is not None else pd.NaT] if pd.notna(t))
    cov = coverage(m, closed_days, horizon, last_seen)
    cov, windows, flags = attribute(m, cov, pts, closed_days=closed_days, polls=polls)
    if len(windows) and windows["correction"].any():
        n = int(windows["correction"].sum())
        warnings.append(f"{n} window(s) where a job's output went DOWN between observations (deleted or re-weighed items); carried as negative pounds")
    if len(flags):
        moved = flags[flags["kind"] == "reassigned"]
        if len(moved):
            warnings.append(f"{len(moved)} shift-day(s) with entries made during another shift's hours ({moved['lbs'].sum():,.0f} lbs), credited to the shift on the clock")
        wk = flags[flags["kind"].isin(["weekend", "closure"])]
        if len(wk):
            warnings.append(f"{len(wk)} weekend/closure shift-day(s) ({wk['lbs'].sum():,.0f} lbs) kept on their own days")
        co = flags[flags["kind"] == "changeover"]
        if len(co):
            warnings.append(f"{len(co)} shift-day(s) with pounds entered on a job after another job took over its line ({co['lbs'].sum():,.0f} lbs), kept on the clock's shift")
    cells = to_cells(cov)
    val = validate(cells, aggregate) if aggregate is not None and Path(aggregate).exists() else None
    open_m = ~m["posted"] & ~m["vanished"]
    meta = dict(
        data_through=horizon.strftime("%Y-%m-%d"), export_date=raw["export_ts"].max().strftime("%Y-%m-%d"),
        first_day=cells["Date"].min().strftime("%Y-%m-%d"),
        last_snapshot=last_snap.isoformat() if last_snap is not None else None,
        last_poll=last_poll.isoformat() if last_poll is not None else None,
        polls=int(len(polls)), snapshots=int(pts["export_ts"].nunique()),
        exports=int(raw.loc[~raw["api"], "export_file"].nunique()),
        shift_hours={k: [a, b] for k, (a, b) in SHIFT_HOURS.items()},
        closures=sorted(d.strftime("%Y-%m-%d") for d in closed_days),
        validation_pct_exact=val["pct_exact"] if val else None, validation_window="Aug 3–21",
        missing_job_lbs=val["missing_job_lbs"] if val else None,
        open_jobs=int(open_m.sum()), open_lbs=float(m.loc[open_m, "Output Qty"].sum()),
        vanished_jobs=sorted(int(j) for j in m.loc[m["vanished"], "Job No"]),
        warnings=warnings,
    )
    if verbose:
        print(f"observations: {meta['exports']} manual exports, {meta['polls']} API polls, {meta['snapshots']} snapshots "
              f"(last poll {meta['last_poll']}) · jobs {len(m)} (open {meta['open_jobs']}, {meta['open_lbs']:,.0f} lbs so far) "
              f"· data through {meta['data_through']}")
        for w in warnings:
            print("warning:", w)
        if val:
            print(f"validation {VALIDATION[0]:%b %d}–{VALIDATION[1]:%b %d}: {val['pct_exact']}% of {val['cells']} shift-days exact; "
                  f"plant {val['plant_est']:,.0f} vs {val['plant_truth']:,.0f}; {len(val['bad'])} disagreeing cell(s)")
    return dict(meta=meta, cells=cells, cov=cov, windows=windows, flags=flags, log=export_log(raw, windows, polls, sites), jobs=m, polls=polls, raw=raw)


if __name__ == "__main__":
    run()
