"""Daily aggregate rows from cieTrade converting jobs plus the End of Shift app.

The hand-built weekly workbooks stopped after 2026-08-21. From CIETRADE_FROM_DATE
on, this module produces the rows the workbook parser used to produce — one per
(date, shift, machine) — so every dashboard keeps working unchanged:

  * pounds come from cieTrade (cietrade_model: posted jobs plus the poller's
    open-job snapshots), per line, mapped to the dashboard's machine names;
  * machine hours, crew hours, operators, material and comments come from
    data/labor_entries.xlsx (the End of Shift web app) when a matching entry
    exists; otherwise the row carries output only;
  * Guillotine follows the workbook convention: rolls in as Actual_Input and no
    Actual_Output, which the dashboard's "with Guillotine support" view fills.

Rows carry Source = "cietrade". Every run regenerates all cieTrade weeks, so a
posting or a late End of Shift entry is picked up next time.

    python3 src/cietrade_daily.py --dry-run
"""
from __future__ import annotations

import argparse
import logging
from datetime import timedelta
from pathlib import Path

import pandas as pd

from config import (
    BALE_LBS_RANGE, BALE_MACHINES, BALE_TYPICAL_LBS, CIETRADE_FROM_DATE, DATA_DIR, DEFAULT_AGGREGATED_DATA, line_to_machine,
    DEFAULT_AGGREGATED_NOTES, LABOR_RATE, PRN_SE_LINES, PRN_SE_NAME, PRN_SE_SITES,
)
from aggregate_daily_data import _categorize_note, dedup_daily, merge_incremental
from atomic import write_atomic_excel, write_with_snapshot
from labor_entries import LABOR_ENTRIES_PATH, load_entries
import cietrade_model as model
from cietrade_live import outage as api_outage

LOG = logging.getLogger("cietrade_daily")
DOW = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
AGG_COLUMNS = [
    "Date", "Day_of_Week", "Week_Start", "Week_End", "Shift", "Machine_Name", "Input_Item", "Actual_Input",
    "Output_Product", "Actual_Output", "Machine_Hours", "Man_Hours", "Operator", "Comment", "Output_per_Hour",
    "Labor_Cost", "Total_Expense", "Cost_per_Pound", "Has_Machine_Hours", "Has_Man_Hours", "Has_Output",
    "Has_Comment", "Data_Quality_Score", "Date_Corrected", "Source", "Basis",
]
BASIS = {"exact": "exact", "spread": "averaged", "partial": "partial"}
STATUS_PATH = DATA_DIR / "cietrade_status.json"
PROVENANCE = {"exact": "", "spread": "cieTrade: averaged over a multi-day job", "partial": "cieTrade: shift in progress at the last poll"}


def _week(d: pd.Timestamp) -> tuple[str, str]:
    mon = d - timedelta(days=d.weekday())
    return mon.strftime("%Y-%m-%d"), (mon + timedelta(days=4)).strftime("%Y-%m-%d")


def _labor_index(labor_path: Path) -> tuple[dict, pd.DataFrame]:
    """(Date, Shift, Machine_Name) -> entry dict, plus the shift notes."""
    if not Path(labor_path).exists():
        return {}, pd.DataFrame()
    entries, notes = load_entries(labor_path)
    idx = {}
    for r in entries.itertuples(index=False):
        if not r.Date or not r.Shift or not r.Machine_Name:
            continue
        idx[(str(r.Date)[:10], str(r.Shift), str(r.Machine_Name))] = r._asdict()
    return idx, notes


def _num(v) -> float:
    try:
        f = float(v)
        return 0.0 if f != f else f
    except (TypeError, ValueError):
        return 0.0


def _text(v) -> str:
    return "" if v is None or (isinstance(v, float) and v != v) else str(v).strip()


def daily_rows(res: dict, labor_path: Path = LABOR_ENTRIES_PATH, from_date: str = CIETRADE_FROM_DATE,
               hourly_rate: float = LABOR_RATE) -> tuple[pd.DataFrame, pd.DataFrame, list[str]]:
    """Aggregate-schema rows and notes for every cieTrade shift-day from ``from_date``."""
    warnings: list[str] = []
    cov = res["cov"]
    keep = cov[(cov["Date"] >= pd.Timestamp(from_date)) & cov["mode"].isin(["exact", "spread", "partial"]) & cov["lbs"].notna()].copy()
    keep["Machine_Name"] = keep["line"].map(line_to_machine)
    lost = keep[keep["Machine_Name"].isna()]
    if len(lost):
        warnings.append("cieTrade lines without a dashboard machine (dropped): " + ", ".join(sorted(lost["line"].unique())))
        keep = keep.dropna(subset=["Machine_Name"])
    labor, shift_notes = _labor_index(labor_path)
    rows, notes = [], []
    rank = {"partial": 3, "spread": 2, "exact": 1}
    for (date, shift, machine), g in keep.groupby(["Date", "Shift", "Machine_Name"]):
        lbs = round(float(g["lbs"].sum()), 1)
        mode = max(g["mode"], key=lambda x: rank[x])
        jobs = ", ".join(str(int(j)) for j in sorted(g["job"].dropna().unique()))
        key = (date.strftime("%Y-%m-%d"), shift, machine)
        lab = labor.get(key, {})
        machine_hours, man_hours = _num(lab.get("Machine_Hours")), _num(lab.get("Man_Hours"))
        operator, material, comment = _text(lab.get("Operator")), _text(lab.get("Material")), _text(lab.get("Comment"))
        downtime = _num(lab.get("Downtime_Minutes"))
        if downtime:
            comment = (comment + " · " if comment else "") + f"down {downtime:.0f} min" + (f" ({_text(lab.get('Downtime_Reason'))})" if _text(lab.get("Downtime_Reason")) else "")
        prov = PROVENANCE[mode]
        clock = "; ".join(sorted({str(n) for n in g.get("note", pd.Series(dtype=str)) if isinstance(n, str) and n}))
        full_comment = " · ".join(x for x in (comment, prov, clock) if x)
        guillotine = machine == "GUILLOTINE"
        actual_input, actual_output = (lbs, 0.0) if guillotine else (lbs, lbs)
        has_mh, has_man, has_out = machine_hours > 0, man_hours > 0, actual_output > 0
        labor_cost = man_hours * hourly_rate
        week_start, week_end = _week(date)
        rows.append({
            "Date": key[0], "Day_of_Week": DOW[date.weekday()], "Week_Start": week_start, "Week_End": week_end,
            "Shift": shift, "Machine_Name": machine, "Input_Item": f"cieTrade job {jobs}" if jobs else "cieTrade",
            "Actual_Input": actual_input, "Output_Product": material, "Actual_Output": actual_output,
            "Machine_Hours": machine_hours, "Man_Hours": man_hours, "Operator": operator, "Comment": full_comment,
            "Output_per_Hour": actual_output / machine_hours if machine_hours > 0 else float("nan"),
            "Labor_Cost": labor_cost, "Total_Expense": labor_cost,
            "Cost_per_Pound": labor_cost / actual_output if actual_output > 0 else float("nan"),
            "Has_Machine_Hours": has_mh, "Has_Man_Hours": has_man, "Has_Output": has_out, "Has_Comment": bool(comment),
            "Data_Quality_Score": has_mh * 25 + has_man * 25 + has_out * 40 + (10 if has_mh == has_out else 0),
            "Date_Corrected": False, "Source": "cietrade", "Basis": BASIS[mode],
        })
        if comment:
            notes.append({"Date": key[0], "Shift": shift, "Machine_Name": machine, "Input_Item": material or "",
                          "Operator": operator, "Note": comment, "Category": _categorize_note(comment)})
    if len(shift_notes):
        for r in shift_notes.itertuples(index=False):
            if str(r.Date)[:10] >= from_date and _text(r.Note):
                notes.append({"Date": str(r.Date)[:10], "Shift": _text(r.Shift), "Machine_Name": "", "Input_Item": "",
                              "Operator": "", "Note": _text(r.Note), "Category": _categorize_note(_text(r.Note))})
    rows_df = pd.DataFrame(rows, columns=AGG_COLUMNS)
    return rows_df, pd.DataFrame(notes, columns=["Date", "Shift", "Machine_Name", "Input_Item", "Operator", "Note", "Category"]), warnings


def end_of_shift_summary(entries: pd.DataFrame, notes: pd.DataFrame, as_of: pd.Timestamp | None = None, days: int = 7,
                         report_days: int = 28) -> dict:
    """What the End of Shift app has delivered: per day and shift, who filed and what it
    covered; the latest downtime and comments; the shift notes. Aggregates only."""
    as_of = pd.Timestamp(as_of or pd.Timestamp.now()).normalize()
    e = entries.copy() if entries is not None and len(entries) else pd.DataFrame(columns=["Date", "Shift", "Machine_Name"])
    if len(e):
        e["Date"] = pd.to_datetime(e["Date"], errors="coerce").dt.strftime("%Y-%m-%d")
        for c in ("Machine_Hours", "Man_Hours", "Downtime_Minutes"):
            e[c] = pd.to_numeric(e.get(c), errors="coerce").fillna(0.0)
        for c in ("Operator", "Downtime_Reason", "Comment", "Submitted_By", "Material"):
            e[c] = e[c].fillna("").astype(str).str.strip() if c in e.columns else ""
    days_list = [(as_of - pd.Timedelta(days=i)).strftime("%Y-%m-%d") for i in range(days)]
    grid = []
    for d in days_list:
        row = {"date": d, "shifts": {}}
        for sh in ("1st", "2nd", "3rd"):
            sub = e[(e["Date"] == d) & (e["Shift"].astype(str) == sh)] if len(e) else e
            if len(sub):
                by = next((str(v) for v in sub.get("Submitted_By", pd.Series(dtype=str)).dropna() if str(v).strip()), "")
                row["shifts"][sh] = {"filed": True, "by": by, "machines": int(sub["Machine_Name"].nunique()),
                                     "machine_hours": round(float(sub["Machine_Hours"].sum()), 1), "man_hours": round(float(sub["Man_Hours"].sum()), 1),
                                     "downtime_min": int(sub["Downtime_Minutes"].sum())}
            else:
                row["shifts"][sh] = {"filed": False}
        grid.append(row)
    recent = []
    if len(e):
        ev = e[(e["Downtime_Minutes"] > 0) | (e["Comment"] != "")]
        ev = ev.sort_values(["Date", "Shift"], ascending=False).head(10)
        for r in ev.itertuples(index=False):
            recent.append({"date": r.Date, "shift": str(r.Shift), "machine": str(r.Machine_Name), "operator": str(getattr(r, "Operator", "") or ""),
                           "hours": round(float(r.Machine_Hours), 2), "downtime_min": int(r.Downtime_Minutes),
                           "reason": str(getattr(r, "Downtime_Reason", "") or ""), "comment": str(getattr(r, "Comment", "") or "")})
    shift_notes = []
    if notes is not None and len(notes):
        n = notes.copy(); n["Date"] = pd.to_datetime(n["Date"], errors="coerce").dt.strftime("%Y-%m-%d")
        for r in n.sort_values("Date", ascending=False).head(6).itertuples(index=False):
            if str(r.Note or "").strip():
                shift_notes.append({"date": r.Date, "shift": str(r.Shift), "note": str(r.Note)})
    # every submitted form of the last ``report_days`` days, as filed: one report per (date, shift)
    reports = []
    if len(e):
        cutoff = (as_of - pd.Timedelta(days=report_days - 1)).strftime("%Y-%m-%d")
        note_idx: dict[tuple, list] = {}
        if notes is not None and len(notes):
            n = notes.copy(); n["Date"] = pd.to_datetime(n["Date"], errors="coerce").dt.strftime("%Y-%m-%d")
            for r in n.itertuples(index=False):
                if str(r.Note or "").strip():
                    note_idx.setdefault((r.Date, str(r.Shift)), []).append(str(r.Note).strip())
        recent_e = e[e["Date"] >= cutoff]
        for (d, sh), sub in recent_e.groupby(["Date", "Shift"], sort=False):
            sub = sub.sort_values("Machine_Name")
            filed_at = next((str(v) for v in sub.get("Captured_At", pd.Series(dtype=str)).dropna() if str(v).strip()), "")
            reports.append({"date": d, "shift": str(sh), "by": next((v for v in sub["Submitted_By"] if v), ""), "filed_at": filed_at,
                            "source": str(sub["Source"].iloc[0]) if "Source" in sub.columns else "",
                            "machines": [{"machine": str(r.Machine_Name), "machine_hours": round(float(r.Machine_Hours), 2), "man_hours": round(float(r.Man_Hours), 2),
                                          "operators": r.Operator, "material": str(getattr(r, "Material", "") or "").replace("nan", ""),
                                          "downtime_min": int(r.Downtime_Minutes), "reason": r.Downtime_Reason, "comment": r.Comment} for r in sub.itertuples(index=False)],
                            "notes": note_idx.get((d, str(sh)), [])})
        reports.sort(key=lambda r: (r["date"], {"1st": 1, "2nd": 2, "3rd": 3}.get(r["shift"], 0)), reverse=True)
    filed = sum(1 for g in grid for v in g["shifts"].values() if v["filed"])
    return {"as_of": as_of.strftime("%Y-%m-%d"), "days": grid, "filed": filed, "entries": int(len(e)),
            "last_filed": (max(e["Date"]) if len(e) else None), "recent": recent, "notes": shift_notes, "reports": reports}


def shift_flags(flags: pd.DataFrame | None, since: pd.Timestamp | None = None, days: int = 28) -> list[dict]:
    """The clock's corrections for the dashboards: entries credited to another shift than
    the job's tag, and weekend/closure work kept on its own day. Newest first."""
    if flags is None or not len(flags):
        return []
    f = flags.copy()
    f["date"] = pd.to_datetime(f["date"])
    lo = f["date"].max() - pd.Timedelta(days=days - 1)
    if since is not None:
        lo = max(lo, since)
    f = f[f["date"] >= lo].sort_values(["date", "shift", "machine"], ascending=[False, True, True])
    return [{"date": r.date.strftime("%Y-%m-%d"), "shift": r.shift, "from_shift": r.from_shift, "kind": r.kind,
             "machine": line_to_machine(r.line, r.line), "job": int(r.job), "lbs": round(float(r.lbs)),
             "windows": int(r.windows), "first": pd.Timestamp(r.first).strftime("%Y-%m-%dT%H:%M"), "last": pd.Timestamp(r.last).strftime("%Y-%m-%dT%H:%M")}
            for r in f.itertuples(index=False)]


def bale_counts(cov: pd.DataFrame, machines: tuple = BALE_MACHINES, lbs_range: tuple = BALE_LBS_RANGE,
                default_lbs: float = BALE_TYPICAL_LBS, min_bales: int = 20) -> dict:
    """Bales per shift-day for the balers, as cieTrade counted them (Output Units).

    ``rows`` lists every baler shift-day with a count: [date, shift, machine, bales]. ``typical``
    is each machine's pounds per bale over the shift-days whose count is believable (pounds per
    bale inside ``lbs_range``); the dashboard uses it to estimate a shift-day whose count was
    not entered. A machine with fewer than ``min_bales`` believable bales keeps ``default_lbs``."""
    lo, hi = lbs_range
    c = cov[cov["mode"].isin(["exact", "spread", "partial"]) & cov["lbs"].notna()].copy()
    c["Machine_Name"] = c["line"].map(line_to_machine)
    c = c[c["Machine_Name"].isin(machines)]
    c["units"] = pd.to_numeric(c["units"], errors="coerce").fillna(0.0) if "units" in c.columns else 0.0
    g = c.groupby(["Date", "Shift", "Machine_Name"], as_index=False).agg(lbs=("lbs", "sum"), units=("units", "sum"))
    typical = {}
    for m in machines:
        sub = g[(g["Machine_Name"] == m) & (g["units"] > 0)]
        ok = sub[(sub["lbs"] / sub["units"]).between(lo, hi)]
        typical[m] = round(float(ok["lbs"].sum() / ok["units"].sum())) if ok["units"].sum() >= min_bales else default_lbs
    rows = [[r.Date.strftime("%Y-%m-%d"), r.Shift, r.Machine_Name, round(float(r.units), 1)] for r in g[g["units"] > 0].itertuples(index=False)]
    return {"machines": [m for m in machines], "range": [lo, hi], "typical": typical, "default": default_lbs, "rows": rows}


def site_summary(res: dict, name: str = PRN_SE_NAME, entries: int = 12) -> dict:
    """Another warehouse's baler for its own page section: pounds and bales per day, the open
    job, and the latest entries. Days are production days; all three shifts are summed, since
    the site's one job carries no shift tag. Nothing here reaches Monroe's totals."""
    from cietrade_live import changes as live_changes

    cov, m, raw, polls = res["cov"], res["jobs"], res["raw"], res["polls"]
    c = cov[cov["mode"].isin(["exact", "spread", "partial"]) & cov["lbs"].notna()]
    c = c.assign(avg=(c["mode"] == "spread") & (c["lbs"].abs() > 0.5))      # pounds spread over the days between two sightings
    d = c.groupby("Date", as_index=False).agg(lbs=("lbs", "sum"), units=("units", "sum"), averaged=("avg", "any"))
    d = d[(d["lbs"].abs() > 0.5) | (d["units"].abs() > 0.05)]
    days = [[r.Date.strftime("%Y-%m-%d"), round(float(r.lbs)), round(float(r.units), 1), int(r.averaged)] for r in d.itertuples(index=False)]
    sites = set(m["Warehouse"])
    snaps = raw[raw["api"] & ~raw["posted"] & raw["Warehouse"].isin(sites)]
    s = pd.DataFrame({"ts": snaps["export_ts"], "job": snaps["Job No"].astype(int), "machine": snaps["Job No"].map(m.set_index("Job No")["machine"]),
                      "shift": snaps["Job No"].map(m.set_index("Job No")["shift"]), "qty": snaps["Output Qty"], "units": snaps["Output Units"].astype(int),
                      "created": snaps["Job No"].map(m.set_index("Job No")["start_dt"])}).dropna(subset=["machine"])
    ch = live_changes(s, polls.assign(ok=polls["ok"].astype(bool)) if len(polls) else polls)
    latest = [{"t": r.t1.strftime("%Y-%m-%dT%H:%M"), "job": int(r.job), "lbs": int(r.lbs), "bales": int(r.units)}
              for r in ch.sort_values("t1", ascending=False).head(entries).itertuples(index=False)]
    last_change = ch.groupby("job")["t1"].max() if len(ch) else pd.Series(dtype="datetime64[ns]")
    open_jobs = [{"job": int(r["Job No"]), "opened": r["start_dt"].strftime("%Y-%m-%dT%H:%M"), "lbs": round(float(r["Output Qty"])),
                  "bales": int(round(float(r["Output Units"]))),
                  "last_entry": last_change[r["Job No"]].strftime("%Y-%m-%dT%H:%M") if r["Job No"] in last_change.index else None}
                 for _, r in m[~m["posted"] & ~m["vanished"]].sort_values("start_dt").iterrows()]
    return {"name": name, "machine": sorted(set(m["machine"]))[0], "first_day": days[0][0] if days else None, "days": days,
            "open_jobs": open_jobs, "entries": latest, "warnings": list(res["meta"].get("warnings", []))}


def prn_southeast(res: dict) -> dict | None:
    """PRN Southeast's summary from the observations the Monroe run already read; None when
    the poll log holds no PRN Southeast job. Never fatal: Monroe's page must still build."""
    if res.get("raw") is None:
        return None
    try:
        prn = model.run(aggregate=None, verbose=False, sites=PRN_SE_SITES, machine_map=PRN_SE_LINES, raw=res["raw"], polls=res["polls"])
        return site_summary(prn)
    except ValueError:
        return None                                          # no job there (yet)
    except Exception as exc:  # noqa: BLE001
        LOG.warning("PRN Southeast summary failed: %s", exc)
        return None


def build_status(res: dict, from_date: str = CIETRADE_FROM_DATE, labor_path: Path = LABOR_ENTRIES_PATH,
                 api_dir: Path = model.CIETRADE_DATA_DIR, previous: dict | None = None) -> dict:
    """What the dashboards need to know beyond the rows: freshness, open jobs, the
    shift-days that have no figure yet (awaiting a poll or a posting) or were closed,
    and what the End of Shift app has delivered."""
    cov = res["cov"]
    meta = res["meta"]
    entries, notes = load_entries(labor_path) if Path(labor_path).exists() else (None, None)
    eos = end_of_shift_summary(entries, notes, as_of=pd.Timestamp(meta.get("data_through")) if meta.get("data_through") else None)
    if entries is None and previous and (previous.get("end_of_shift") or {}).get("entries"):
        eos = dict(previous["end_of_shift"], carried=True)         # no sheet on this machine: keep the last known reports
    recent = cov[cov["Date"] >= pd.Timestamp(from_date)]
    awaiting = recent[recent["mode"] == "not yet posted"]
    awaiting_cells = sorted({(d.strftime("%Y-%m-%d"), s, line_to_machine(ln, ln))
                             for d, s, ln in zip(awaiting["Date"], awaiting["Shift"], awaiting["line"])})
    return {
        "shift_flags": shift_flags(res.get("flags"), since=pd.Timestamp(from_date)),
        "data_through": meta.get("data_through"), "last_poll": meta.get("last_poll"),
        "last_snapshot": meta.get("last_snapshot"), "polls": meta.get("polls", 0),
        "open_jobs": meta.get("open_jobs", 0), "open_lbs": round(float(meta.get("open_lbs", 0.0))),
        "from_date": from_date, "closures": meta.get("closures", []),
        "awaiting": [list(c) for c in awaiting_cells], "warnings": list(meta.get("warnings", [])),
        "end_of_shift": eos,
        "bales": bale_counts(cov), "prn_se": prn_southeast(res),
        **{k: v for k, v in api_outage(model.load_polls(api_dir)).items() if k in ("api_down_since", "failed_polls", "last_error")},
        "generated": pd.Timestamp.now().strftime("%Y-%m-%dT%H:%M:%S"),
    }


LABOR_FIELDS = ["Machine_Hours", "Man_Hours", "Operator", "Output_Product", "Labor_Cost", "Total_Expense"]


def carry_labor(rows: pd.DataFrame, existing: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """When the End of Shift file is absent (a machine that does not pull the sheet), keep
    the hours, crew and material already on file for the same shift-day-machine rather
    than writing rows with none. Returns the rows and how many were filled."""
    if not len(rows) or not len(existing):
        return rows, 0
    prev = existing[(existing["Source"] == "cietrade") & ((existing["Machine_Hours"] > 0) | (existing["Man_Hours"] > 0))]
    if not len(prev):
        return rows, 0
    key = lambda df: df["Date"].astype(str).str[:10] + "|" + df["Shift"].astype(str) + "|" + df["Machine_Name"].astype(str)
    prev = prev.assign(_k=key(prev)).drop_duplicates("_k", keep="last").set_index("_k")
    rows = rows.copy()
    rk = key(rows)
    hit = rk.isin(prev.index) & (rows["Machine_Hours"] <= 0) & (rows["Man_Hours"] <= 0)
    if not hit.any():
        return rows, 0
    src = prev.loc[rk[hit]]
    for c in LABOR_FIELDS:
        rows.loc[hit, c] = src[c].to_numpy()
    rows.loc[hit, "Comment"] = [(" · ".join(x for x in (str(pc) if isinstance(pc, str) else "", nc) if x)) for pc, nc in zip(src["Comment"].to_numpy(), rows.loc[hit, "Comment"])]
    mh, man, out = rows.loc[hit, "Machine_Hours"], rows.loc[hit, "Man_Hours"], rows.loc[hit, "Actual_Output"]
    rows.loc[hit, "Output_per_Hour"] = (out / mh.where(mh > 0)).to_numpy()
    rows.loc[hit, "Cost_per_Pound"] = (rows.loc[hit, "Labor_Cost"] / out.where(out > 0)).to_numpy()
    rows.loc[hit, "Has_Machine_Hours"], rows.loc[hit, "Has_Man_Hours"] = (mh > 0).to_numpy(), (man > 0).to_numpy()
    rows.loc[hit, "Has_Comment"] = rows.loc[hit, "Comment"].astype(str).str.len().gt(0).to_numpy()
    rows.loc[hit, "Data_Quality_Score"] = ((mh > 0) * 25 + (man > 0) * 25 + (out > 0) * 40 + ((mh > 0) == (out > 0)) * 10).to_numpy()
    return rows, int(hit.sum())


def update_aggregate(rows: pd.DataFrame, notes: pd.DataFrame, agg_path: Path = DEFAULT_AGGREGATED_DATA,
                     notes_path: Path = DEFAULT_AGGREGATED_NOTES, from_date: str = CIETRADE_FROM_DATE,
                     dry_run: bool = False, labor_present: bool = True) -> dict:
    """Replace the cieTrade weeks of the aggregate with ``rows``; keep everything else.
    Without the End of Shift file, labor fields already on file are carried over."""
    existing = pd.read_excel(agg_path) if Path(agg_path).exists() else pd.DataFrame(columns=AGG_COLUMNS)
    if "Source" not in existing.columns:
        existing["Source"] = "workbook"
    existing["Source"] = existing["Source"].fillna("workbook")
    carried = 0
    if not labor_present:
        rows, carried = carry_labor(rows, existing)
    workbook_late = existing[(existing["Source"] != "cietrade") & (existing["Date"].astype(str) >= from_date)]
    summary = {"rows": int(len(rows)), "days": int(rows["Date"].nunique()) if len(rows) else 0,
               "with_hours": int((rows["Machine_Hours"] > 0).sum()) if len(rows) else 0,
               "through": rows["Date"].max() if len(rows) else None, "pre_snapshot": None, "records": int(len(existing)),
               "skipped_weeks": [], "labor_carried": carried}
    if len(workbook_late):
        # a workbook exists for these weeks after all — it wins, cieTrade rows step aside
        wk = set(workbook_late["Week_Start"].astype(str))
        summary["skipped_weeks"] = sorted(wk)
        rows = rows[~rows["Week_Start"].isin(wk)]
    merged = merge_incremental(existing, rows) if len(rows) else existing
    merged, _ = dedup_daily(merged)
    merged = merged.sort_values(["Date", "Shift", "Machine_Name"], kind="stable").reset_index(drop=True)
    summary["records"] = int(len(merged))
    if dry_run:
        return summary
    r = write_with_snapshot(Path(agg_path), lambda tmp: merged.to_excel(tmp, index=False),
                            snapshot_dir=DATA_DIR / "snapshots", new_row_count=len(merged))
    summary["pre_snapshot"] = r.get("snapshot")
    old_notes = pd.read_excel(notes_path) if Path(notes_path).exists() else pd.DataFrame(columns=notes.columns)
    kept = old_notes[old_notes["Date"].astype(str) < from_date]
    write_atomic_excel(pd.concat([kept, notes], ignore_index=True), Path(notes_path), index=False)
    return summary


def run(dry_run: bool = False, verbose: bool = True, status_path: Path = STATUS_PATH) -> dict:
    import json
    res = model.run(verbose=verbose)
    rows, notes, warnings = daily_rows(res)
    labor_present = Path(LABOR_ENTRIES_PATH).exists()
    previous = None
    if Path(status_path).exists():
        try:
            previous = json.loads(Path(status_path).read_text())
        except ValueError:
            previous = None
    summary = update_aggregate(rows, notes, dry_run=dry_run, labor_present=labor_present)
    status = build_status(res, previous=previous)
    if not labor_present:
        warnings.append(f"End of Shift file missing ({LABOR_ENTRIES_PATH.name}): hours carried over for {summary.get('labor_carried', 0)} row(s)"
                        + (", last known reports kept" if (status.get("end_of_shift") or {}).get("carried") else ", no reports on file")
                        + " — run src/labor_sheet.py on this machine (setup/LABOR_CAPTURE.md)")
    if not dry_run:
        tmp = Path(status_path).with_suffix(".tmp")
        tmp.write_text(json.dumps(status, indent=1))
        tmp.replace(status_path)
    summary["awaiting_cells"] = len(status["awaiting"])
    lp = Path(LABOR_ENTRIES_PATH)
    summary["end_of_shift"] = {"file": str(lp), "exists": lp.exists(), "bytes": lp.stat().st_size if lp.exists() else 0,
                               "entries": status["end_of_shift"].get("entries", 0), "reports": len(status["end_of_shift"].get("reports", [])),
                               "last_filed": status["end_of_shift"].get("last_filed")}
    summary["warnings"] = warnings + list(res["meta"].get("warnings", []))
    summary["last_poll"] = res["meta"].get("last_poll")
    return summary


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dry-run", action="store_true", help="compute the rows, write nothing")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    s = run(dry_run=args.dry_run)
    print(f"cieTrade rows: {s['rows']} over {s['days']} days through {s['through']} ({s['with_hours']} with hours) "
          f"-> aggregate {s['records']} records" + (" [dry run]" if args.dry_run else ""))
    for w in s["warnings"]:
        print("warning:", w)
