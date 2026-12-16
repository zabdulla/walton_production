"""The production dashboard: docs/index.html.

One page (Today · Live · Week · Shifts · Machines · PRN Southeast · More), a sidebar on desktop
that becomes a bottom tab bar on a phone. The page carries the last 26 weeks of
shift-day-machine rows (pounds, machine hours, man hours, expense, bales on the balers) as JSON and renders
every view in the browser, so the day, week, shift and metric selectors need no
rebuild. Inputs are the same as the current site: data/aggregated_daily_data.xlsx,
data/cietrade_status.json (End of Shift reports, freshness) and the live feed gist
(fetched client-side). Charts are inline SVG in the Financial Times manner: message
titles, hairline horizontal grid, direct labels, the latest point hollow.
See design/DESIGN.md.

    python3 src/build_beta_dashboard.py               # -> docs/index.html (the classic pages live under docs/classic/)
"""
from __future__ import annotations

import argparse
import html as _h
import json
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import BALE_LBS_RANGE, BALE_MACHINES, BALE_TYPICAL_LBS, DATA_DIR, DEFAULT_WEEKS, LIVE_FEED_URL, PROJECT_ROOT, RUNNING_AVG_WINDOW, machine_rank  # noqa: E402

DEFAULT_INPUT = DATA_DIR / "aggregated_daily_data.xlsx"
STATUS_PATH = DATA_DIR / "cietrade_status.json"
DEFAULT_OUTPUT = PROJECT_ROOT / "docs" / "index.html"
SHIFTS = ("1st", "2nd", "3rd", "unspecified")
EMBED_WEEKS = 26                                   # complete weeks carried in the page, plus the current one
# Fixed categorical slot per machine (validated order, see design/DESIGN.md). Colour follows the entity.
MACHINE_SLOT = {"EXTRUDER": 1, "AUTO TIE BALER": 2, "GRINDER": 3, "GUILLOTINE": 4, "SHREDDER": 5, "GREEN MAX DENSIFIER (NEW)": 6}
SLOT_HEX = {1: "#2a78d6", 2: "#eb6834", 3: "#1baf7a", 4: "#eda100", 5: "#e87ba4", 6: "#008300", 7: "#4a3aa7"}
PRETTY = {"AUTO TIE BALER": "Auto Tie Baler", "GREEN MAX DENSIFIER (NEW)": "Green Max Densifier", "AVANGUARD DENSIFIER (OLD)": "Avanguard Densifier",
          "SMALL GRINDER": "Small Grinder", "BALER 1": "Baler 1", "BALER 2": "Baler 2"}

e = _h.escape


def pretty(m: str) -> str:
    return PRETTY.get(m, m.title())


def slot_color(m: str) -> str:
    return SLOT_HEX[MACHINE_SLOT.get(m, 7)]


def load(agg_path: Path = DEFAULT_INPUT, status_path: Path = STATUS_PATH) -> tuple[pd.DataFrame, dict]:
    df = pd.read_excel(agg_path)
    df["Date"] = pd.to_datetime(df["Date"]).dt.normalize()
    out = pd.to_numeric(df["Actual_Output"], errors="coerce").fillna(0.0)
    inp = pd.to_numeric(df["Actual_Input"], errors="coerce").fillna(0.0) if "Actual_Input" in df.columns else 0.0
    guillotine = df["Machine_Name"].astype(str).str.contains("GUILLOTINE", case=False, na=False)
    df["lbs"] = out.where(~(guillotine & (out == 0)), inp)          # the support basis: Guillotine's rolls count when it books no output
    df["Shift"] = df["Shift"].astype(str)
    for c in ("Machine_Hours", "Man_Hours", "Total_Expense"):
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0) if c in df.columns else 0.0
    status = json.loads(status_path.read_text()) if status_path.exists() else {}
    return df, status


def dataset(df: pd.DataFrame, status: dict, today: date | None = None, weeks: int = EMBED_WEEKS) -> dict:
    """Everything the page renders from: compact rows for the last `weeks` complete weeks plus the current one."""
    today = today or date.today()
    monday = today - timedelta(days=today.weekday())
    start = pd.Timestamp(monday - timedelta(weeks=weeks))
    d = df[(df["Date"] >= start) & (df["Date"] <= pd.Timestamp(today))].copy()
    d["Shift"] = d["Shift"].where(d["Shift"].isin(SHIFTS[:3]), "unspecified")
    g = d.groupby(["Date", "Shift", "Machine_Name"], as_index=False).agg(lbs=("lbs", "sum"), mh=("Machine_Hours", "sum"), manh=("Man_Hours", "sum"), cost=("Total_Expense", "sum"))
    g = g[(g["lbs"] != 0) | (g["mh"] > 0) | (g["cost"] > 0)]
    totals = g.groupby("Machine_Name")["lbs"].sum()
    machines = sorted(totals.index, key=lambda m: (machine_rank(m), -totals[m]))   # config.MACHINE_ORDER, the same on every view
    dates = sorted(x.strftime("%Y-%m-%d") for x in g["Date"].unique())
    di = {s: i for i, s in enumerate(dates)}
    mi = {m: i for i, m in enumerate(machines)}
    bales = status.get("bales") or {}
    counted = {(d_, s_, m_): u for d_, s_, m_, u in bales.get("rows", [])}       # cieTrade's bale count per baler shift-day
    rows = [[di[r.Date.strftime("%Y-%m-%d")], SHIFTS.index(r.Shift), mi[r.Machine_Name], round(float(r.lbs)), round(float(r.mh), 2), round(float(r.manh), 2), round(float(r.cost), 2),
             counted.get((r.Date.strftime("%Y-%m-%d"), r.Shift, r.Machine_Name), 0)]
            for r in g.itertuples(index=False)]
    have = df.loc[df["Date"] <= pd.Timestamp(today), "Date"]
    data_through = (have.max() if len(have) else pd.Timestamp(today)).strftime("%Y-%m-%d")
    eos = status.get("end_of_shift") or {}
    normals = {}
    for wd in range(7):
        dd = sorted({x for x in g["Date"].unique() if x.weekday() == wd and x < pd.Timestamp(today)})[-4:]
        if not dd:
            continue
        sub = g[g["Date"].isin(dd)]
        normals[str(wd)] = {"n": len(dd), "total": round(float(sub["lbs"].sum()) / len(dd)),
                            "per": {m: round(float(v) / len(dd)) for m, v in sub.groupby("Machine_Name")["lbs"].sum().items() if v > 0},
                            "shifts": {sh: round(float(v) / len(dd)) for sh, v in sub.groupby("Shift")["lbs"].sum().items()}}
    return {
        "normals": normals, "shift_hours": {k: list(v) for k, v in __import__("config").SHIFT_HOURS.items()},
        "today": today.isoformat(), "data_through": data_through, "last_poll": status.get("last_poll"), "api_down_since": status.get("api_down_since"),
        "open_jobs": status.get("open_jobs", 0), "open_lbs": status.get("open_lbs", 0), "closures": status.get("closures", []),
        "machines": machines, "names": {m: pretty(m) for m in machines}, "colors": {m: slot_color(m) for m in machines},
        "shifts": list(SHIFTS), "dates": dates, "rows": rows,
        "reports": sorted(eos.get("reports", []), key=lambda r: (r["date"], r["shift"])),
        "flags": list(status.get("shift_flags", [])),
        "bale": {"machines": list(bales.get("machines", BALE_MACHINES)), "lo": bales.get("range", BALE_LBS_RANGE)[0], "hi": bales.get("range", BALE_LBS_RANGE)[1],
                 "typ": dict(bales.get("typical", {})), "def": bales.get("default", BALE_TYPICAL_LBS)},
        "prn": status.get("prn_se"),
        "avg_window": RUNNING_AVG_WINDOW, "facet_weeks": DEFAULT_WEEKS, "feed": LIVE_FEED_URL,
    }


# ---------------------------------------------------------------- page

CSS = r"""
:root { color-scheme: light;
  --page:#faf9f6; --card:#ffffff; --ink:#111827; --ink-2:#4b5563; --muted:#6b7280; --line:rgba(17,24,39,.10); --grid:#e7e5e0; --track:#f1efe9;
  --brand:#0b6e4f; --brand-ink:#0b6e4f; --brand-soft:#e7f3ee; --good:#0ca30c; --good-ink:#006300; --warn:#b45309; --bad:#d03b3b;
  --raw:#c9c6bf; --nav-w:240px; }
:root[data-theme="dark"] { color-scheme: dark; --page:#111210; --card:#1a1b18; --ink:#f3f4f1; --ink-2:#c3c2b7; --muted:#9a9890; --line:rgba(255,255,255,.10); --grid:#2c2c2a; --track:#24251f;
  --brand:#2d9a72; --brand-ink:#5cc79b; --brand-soft:#173327; --good-ink:#4fc36a; --warn:#f2b45a; --raw:#3a3a36; }
@media (prefers-color-scheme: dark) { :root:not([data-theme="light"]) { color-scheme: dark; --page:#111210; --card:#1a1b18; --ink:#f3f4f1; --ink-2:#c3c2b7; --muted:#9a9890; --line:rgba(255,255,255,.10); --grid:#2c2c2a; --track:#24251f;
  --brand:#2d9a72; --brand-ink:#5cc79b; --brand-soft:#173327; --good-ink:#4fc36a; --warn:#f2b45a; --raw:#3a3a36; } }
* { box-sizing:border-box; }
html, body { margin:0; background:var(--page); color:var(--ink); font:15px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif; }
a { color:var(--brand-ink); }
.app { display:grid; grid-template-columns:var(--nav-w) minmax(0,1fr); min-height:100vh; }
.app.collapsed { --nav-w:64px; }
/* sidebar */
.side { position:sticky; top:0; height:100vh; border-right:1px solid var(--line); padding:18px 12px; display:flex; flex-direction:column; gap:4px; background:var(--card); }
.brand { display:flex; align-items:center; gap:10px; padding:6px 8px 16px; }
.brand .mark { width:28px; height:28px; border-radius:7px; background:var(--brand); flex:none; }
.brand b { font-size:14px; letter-spacing:.01em; white-space:nowrap; } .brand small { display:block; color:var(--muted); font-size:11px; white-space:nowrap; }
.nav a { display:flex; align-items:center; gap:10px; padding:9px 10px; border-radius:8px; color:var(--ink-2); text-decoration:none; font-weight:500; white-space:nowrap; }
.nav a:hover { background:var(--brand-soft); color:var(--ink); } .nav a.active { background:var(--brand-soft); color:var(--brand-ink); font-weight:600; }
.nav svg { width:18px; height:18px; flex:none; stroke:currentColor; fill:none; stroke-width:1.8; stroke-linecap:round; stroke-linejoin:round; }
.side .spacer { flex:1; }
.side-foot { font-size:12px; color:var(--muted); padding:8px 10px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.icon-btn { font:inherit; font-size:12px; color:var(--muted); background:transparent; border:1px solid var(--line); border-radius:8px; padding:6px 10px; cursor:pointer; text-align:left; white-space:nowrap; }
.icon-btn:hover { color:var(--ink); background:var(--brand-soft); }
.app.collapsed .brand b, .app.collapsed .brand small, .app.collapsed .nav a span, .app.collapsed .side-foot, .app.collapsed .icon-btn span { display:none; }
.app.collapsed .nav a { justify-content:center; padding:10px; } .app.collapsed .icon-btn { text-align:center; }
/* main */
.main { padding:22px 28px 40px; max-width:1120px; }
.topbar { display:flex; align-items:baseline; justify-content:space-between; gap:12px; margin-bottom:14px; }
.topbar h1 { margin:0; font-size:22px; font-weight:650; letter-spacing:-.01em; } .topbar .date { color:var(--muted); font-size:13px; }
.controls { display:flex; flex-wrap:wrap; align-items:center; gap:8px 14px; margin:0 0 12px; } .controls-note { font-size:13px; color:var(--muted); flex-basis:100%; }
.seg { display:inline-flex; gap:4px; flex-wrap:wrap; } .seg-btn { font:inherit; font-size:13px; font-weight:600; color:var(--ink-2); background:var(--card); border:1px solid var(--line); border-radius:8px; padding:6px 11px; cursor:pointer; }
.seg-btn.active { background:var(--brand); border-color:var(--brand); color:#fff; }
.pager { display:inline-flex; align-items:center; gap:4px; } .pager button { font:inherit; font-size:14px; color:var(--ink-2); background:var(--card); border:1px solid var(--line); border-radius:8px; width:34px; height:34px; cursor:pointer; }
.pager button:disabled { opacity:.35; cursor:default; }
.sel { font:inherit; font-size:14px; font-weight:600; color:var(--ink); background:var(--card); border:1px solid var(--line); border-radius:8px; padding:6px 10px; height:34px; max-width:60vw; }
.hero { padding:4px 0 14px; } .hero-label { font-size:13px; color:var(--muted); } .hero-value { font-size:44px; font-weight:700; letter-spacing:-.02em; line-height:1.1; }
.hero-sub { font-size:13px; color:var(--ink-2); margin-top:4px; }
.stats { display:grid; grid-template-columns:repeat(4, minmax(0,1fr)); gap:12px; margin-bottom:14px; }
.stat { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:14px 16px 12px; min-height:96px; }
.stat-label { font-size:12px; color:var(--muted); margin-bottom:4px; } .stat-value { font-size:26px; font-weight:650; letter-spacing:-.01em; } .stat-value .of { font-size:16px; color:var(--muted); font-weight:500; }
.stat-sub { font-size:12px; color:var(--ink-2); margin-top:3px; } .stat-sub.up, .up { color:var(--good-ink); } .stat-sub.down, .down { color:var(--bad); } .stat-sub.warn, .warn { color:var(--warn); }
.card { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:16px 18px; margin-bottom:14px; }
.card-head { display:flex; flex-wrap:wrap; align-items:baseline; justify-content:space-between; gap:4px 14px; margin-bottom:8px; }
.card h2 { margin:0; font-size:16px; font-weight:650; } .card-meta { font-size:12px; color:var(--muted); } .card-foot { font-size:12px; color:var(--muted); margin-top:8px; }
/* headline bars (Today) */
.bars { display:grid; grid-template-columns:minmax(0,1fr); gap:8px; margin-top:6px; }
.bar-row { display:grid; grid-template-columns:10px 150px minmax(0,1fr) 72px; gap:10px; align-items:center; font-size:14px; }
.bar-name { font-weight:600; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.bar-track { position:relative; height:22px; background:var(--track); border-radius:0 4px 4px 0; }
.bar-fill { position:absolute; left:0; top:0; bottom:0; border-radius:0 4px 4px 0; min-width:2px; }
.bar-seg { position:absolute; top:0; bottom:0; box-shadow:inset -2px 0 0 var(--card); overflow:hidden; cursor:default; touch-action:manipulation; } .bar-seg[data-end] { border-radius:0 4px 4px 0; box-shadow:none; }
.bar-seg span { position:absolute; left:6px; top:0; line-height:22px; font-size:10px; font-weight:600; letter-spacing:.04em; color:#fff; opacity:.9; white-space:nowrap; }
:root[data-theme="dark"] .bar-seg span { color:#111; } @media (prefers-color-scheme: dark) { :root:not([data-theme="light"]) .bar-seg span { color:#111; } }
.bar-norm { position:absolute; top:-3px; bottom:-3px; width:2px; background:var(--ink-2); }
.bar-val { text-align:right; font-weight:650; font-variant-numeric:tabular-nums; } .bar-sub { grid-column:2/5; font-size:11px; color:var(--muted); margin-top:-4px; }
.bar-val small { display:block; font-size:11px; font-weight:500; }
td.num small.bl { display:block; font-size:11px; font-weight:500; color:var(--muted); } #prnFeed li { grid-template-columns:132px 1fr auto; } .wkbar { display:inline-block; height:8px; border-radius:0 3px 3px 0; background:var(--brand); vertical-align:middle; min-width:1px; }
.empty { color:var(--muted); font-size:14px; padding:8px 0; }
.flags { list-style:none; margin:8px 0 0; padding:0; font-size:13px; color:var(--ink-2); } .flags:empty { display:none; }
.flags li { display:flex; gap:8px; align-items:flex-start; padding:6px 0; border-top:1px solid var(--line); } .flags svg { width:16px; height:16px; flex:none; stroke:var(--warn); fill:none; stroke-width:2; stroke-linecap:round; stroke-linejoin:round; margin-top:1px; }
.key { display:flex; flex-wrap:wrap; gap:4px 18px; align-items:center; font-size:12px; color:var(--ink-2); margin-top:10px; } .key:empty { display:none; } .key span { display:inline-flex; align-items:center; gap:6px; }
.key .k-tick { display:inline-block; width:2px; height:14px; background:var(--ink-2); } .key .k-sh { display:inline-block; width:10px; height:10px; background:var(--ink-2); margin-right:-4px; } .key .k-sh:last-of-type { margin-right:2px; }
.key details { display:inline; } .key summary { display:inline; cursor:pointer; color:var(--brand-ink); list-style:none; } .key summary::-webkit-details-marker { display:none; } .key details[open] summary::after { content:": "; }
.strip { display:grid; grid-template-columns:1.5fr 1fr 1fr 1fr; background:var(--card); border:1px solid var(--line); border-radius:12px; padding:12px 18px; margin-bottom:14px; }
.strip > div { padding:0 18px; border-left:1px solid var(--line); min-width:0; } .strip > div:first-child { padding-left:0; border-left:0; }
.strip .sl { font-size:12px; color:var(--muted); } .strip .sv { font-size:30px; font-weight:700; letter-spacing:-.02em; line-height:1.15; white-space:nowrap; } .strip .sv .unit { font-size:14px; font-weight:500; color:var(--muted); }
.strip .sv .small { font-size:18px; font-weight:650; } .strip .ss { font-size:12px; color:var(--ink-2); margin-top:2px; } .strip .dot { margin:0 8px 0 0; vertical-align:2px; } .dot.off { background:var(--muted); }
.sw { width:10px; height:10px; border-radius:3px; display:inline-block; vertical-align:-1px; flex:none; }
.legend { display:flex; flex-wrap:wrap; gap:4px 14px; font-size:12px; color:var(--ink-2); margin:2px 0 8px; } .legend span { display:inline-flex; align-items:center; gap:6px; }
svg.live { width:100%; max-width:100%; height:auto; display:block; } svg.live .grid, svg.live .axis { stroke:var(--grid); stroke-width:1; } svg.live .band { stroke:var(--grid); stroke-width:1; }
svg.live .tick { font-size:11px; fill:var(--muted); } svg.live .yest { fill:none; stroke:var(--raw); stroke-width:1.5; stroke-linejoin:round; } svg.live .ylab { font-size:11px; fill:var(--muted); }
svg.live .today { fill:none; stroke:var(--brand); stroke-width:2; stroke-linejoin:round; stroke-linecap:round; } svg.live .end { fill:var(--card); stroke:var(--brand); stroke-width:2; }
svg.live .now { stroke:var(--ink-2); stroke-width:1; opacity:.5; } svg.live .endlab { font-size:12px; font-weight:650; fill:var(--ink); }
.legend .shades { margin-left:auto; color:var(--muted); } .legend .shades i { display:inline-block; width:10px; height:10px; border-radius:2px; background:var(--ink-2); margin-right:2px; } .legend .shades i:last-of-type { margin-right:6px; }
.legend .key { display:inline-block; width:14px; height:0; border-top:2px solid var(--brand); } .legend .key.yest { border-top:1.5px solid var(--raw); }
.dot { display:inline-block; width:9px; height:9px; border-radius:50%; background:var(--good); margin-left:8px; vertical-align:middle; } .dot.stale { background:var(--warn); } .dot.down { background:var(--bad); }
.feed { list-style:none; margin:0; padding:0; font-size:13px; } .feed li.empty { display:block; color:var(--muted); border-top:0; } .feed li.more { display:block; padding-top:10px; } .feed li { display:grid; grid-template-columns:64px 1fr auto; gap:10px; padding:6px 0; border-top:1px solid var(--line); }
.tiles { display:grid; grid-template-columns:repeat(auto-fit, minmax(150px, 1fr)); gap:10px; margin:0 0 14px; }
.tile { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:12px 14px; min-width:0; }
.tile .tn { display:flex; align-items:center; gap:8px; font-size:12px; color:var(--muted); white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.tile .tv { font-size:24px; font-weight:650; line-height:1.15; margin-top:4px; letter-spacing:-.01em; font-variant-numeric:tabular-nums; } .tile .tv .unit { font-size:12px; font-weight:500; color:var(--muted); margin-left:4px; }
.tile .ts { font-size:12px; color:var(--muted); margin-top:4px; font-variant-numeric:tabular-nums; } .tile .tf { font-size:12px; color:var(--warn); font-weight:600; margin-top:4px; }
.tile.empty { grid-column:1 / -1; color:var(--muted); font-size:14px; padding:8px 0; background:transparent; border:0; }
.feed .t { color:var(--muted); font-variant-numeric:tabular-nums; white-space:nowrap; } .feed .v { font-weight:600; font-variant-numeric:tabular-nums; } .feed .v.neg { color:var(--bad); }
.table-wrap { overflow-x:auto; } table { width:100%; border-collapse:collapse; font-size:14px; }
th { font-size:11px; color:var(--muted); font-weight:600; text-align:left; text-transform:uppercase; letter-spacing:.04em; padding:6px 8px; border-bottom:1px solid var(--line); }
td { padding:8px; border-bottom:1px solid var(--line); vertical-align:top; } td.num, th.num { text-align:right; font-variant-numeric:tabular-nums; white-space:nowrap; }
td.mname { white-space:nowrap; font-weight:600; } td.mname .sw { margin-right:6px; } td.total { font-weight:650; } tfoot td { font-weight:650; border-top:2px solid var(--line); border-bottom:0; }
.muted { color:var(--muted); } table.sheet { font-size:13px; } table.sheet td.c { color:var(--ink-2); }
.notes { font-size:13px; margin-top:8px; } .notes ul { margin:4px 0 0 18px; padding:0; }
.day { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:12px 16px; margin-bottom:10px; } .day.expanded { border-color:var(--brand); }
.day-row { display:grid; grid-template-columns:170px repeat(3, minmax(0,1fr)); gap:12px; align-items:center; }
.day-name { font-weight:650; font-size:14px; } .day-name span { display:block; font-size:12px; font-weight:500; color:var(--muted); }
.chip { font:inherit; text-align:left; display:flex; flex-direction:column; gap:2px; min-height:48px; padding:8px 12px; border:1px solid var(--line); border-radius:8px; background:var(--card); color:var(--ink); cursor:pointer; }
.chip b { font-size:13px; font-weight:650; } .chip span { font-size:12px; color:var(--ink-2); } .chip.open { border-color:var(--brand); background:var(--brand-soft); } .chip.missing { border-style:dashed; cursor:default; } .chip:not([disabled]):hover { border-color:var(--brand); }
.day-sheet { margin-top: 12px; padding-top:10px; border-top:1px solid var(--line); display:flex; flex-direction:column; gap:8px; }
/* svg charts */
svg.stack { width:100%; max-width:100%; height:auto; display:block; } #weekChart { min-height:220px; } svg.stack .seg { stroke:none; } svg.stack .outline { fill:none; stroke-width:1; pointer-events:none; } svg.stack .val { font-size:11px; fill:var(--ink); font-weight:600; }
svg.stack .tick, svg.facet .tick { font-size:11px; fill:var(--muted); } svg.stack .axis, svg.facet .axis { stroke:var(--grid); stroke-width:1; }
svg.stack .rule { stroke:var(--ink-2); stroke-width:1; } svg.stack .rule-lab { font-size:11px; fill:var(--ink-2); }
svg.stack .rule-lab, svg.stack .val { stroke:var(--card); stroke-width:3; paint-order:stroke; stroke-linejoin:round; } svg.stack .muted { fill:var(--muted); font-size:12px; }
.facets { display:grid; grid-template-columns:repeat(auto-fill, minmax(300px,1fr)); gap:12px; }
.facet-card { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:12px 14px 8px; }
.facet-head { display:flex; align-items:baseline; gap:6px; font-size:14px; margin-bottom:4px; } .facet-val { margin-left:auto; font-weight:650; font-size:15px; white-space:nowrap; } .facet-val small { color:var(--muted); font-weight:400; font-size:11px; }
.facet-sub { font-size:12px; color:var(--ink-2); min-height:16px; }
svg.facet { width:100%; height:auto; display:block; touch-action:none; } svg.facet .grid { stroke:var(--grid); stroke-width:1; } svg.facet .raw { fill:none; stroke:var(--raw); stroke-width:1.2; stroke-linejoin:round; }
svg.facet .avg { fill:none; stroke:var(--brand); stroke-width:2; stroke-linejoin:round; stroke-linecap:round; } svg.facet .end { fill:var(--card); stroke:var(--brand); stroke-width:2; }
svg.facet .endlab { font-size:12px; font-weight:650; fill:var(--ink); } svg.facet .xh { stroke:var(--ink-2); stroke-width:1; } svg.facet .hover-dot { fill:var(--brand); stroke:var(--card); stroke-width:2; }
.tip { position:fixed; z-index:20; pointer-events:none; background:var(--card); border:1px solid var(--line); border-radius:8px; box-shadow:0 6px 20px rgba(16,24,32,.12); padding:8px 10px; font-size:12px; display:none; min-width:150px; }
.tip b { font-size:13px; } .tip .r { display:flex; justify-content:space-between; gap:12px; }
.links { list-style:none; margin:0; padding:0; } .links li { padding:10px 0; border-top:1px solid var(--line); display:grid; gap:2px; } .links li:first-child { border-top:0; } .links span { font-size:12px; color:var(--muted); }
.tabbar { display:none; } .only-phone { display:none; }
.banner { background:#fdf2f2; border:1px solid #f1b8b8; color:#8a1c1c; border-radius:8px; padding:8px 12px; font-size:13px; margin-bottom:12px; }
@media (max-width: 900px) {
  .app { grid-template-columns:minmax(0,1fr); } .side { display:none; } .main { min-width:0; }
  .main { padding:14px 16px 84px; }
  .topbar h1 { font-size:18px; } .hero-value { font-size:38px; }
  .tiles { grid-template-columns:repeat(2, minmax(0,1fr)); gap:8px; } .tile { padding:10px 12px; } .tile .tv { font-size:20px; }
  .stats { grid-template-columns:repeat(2, minmax(0,1fr)); gap:8px; } .stat { padding:12px 12px 10px; min-height:0; } .stat-value { font-size:22px; }
  .bar-row { grid-template-columns:10px 96px minmax(0,1fr) 62px; gap:8px; font-size:13px; }
  .only-desk { display:none; } .only-phone { display:inline-block; }
  .tabbar { display:grid; grid-template-columns:repeat(5,1fr); position:fixed; left:0; right:0; bottom:0; background:var(--card); border-top:1px solid var(--line); padding:6px 4px calc(6px + env(safe-area-inset-bottom)); z-index:10; }
  .tabbar a { display:flex; flex-direction:column; align-items:center; gap:3px; font-size:11px; color:var(--muted); text-decoration:none; padding:4px 0; }
  .tabbar a.active { color:var(--brand-ink); font-weight:600; } .tabbar svg { width:22px; height:22px; stroke:currentColor; fill:none; stroke-width:1.8; stroke-linecap:round; stroke-linejoin:round; }
  .facets { grid-template-columns:1fr; }
  .card.wk { display:flex; flex-direction:column; } .card.wk #weekLegend { order:3; margin:8px 0 0; }
  .strip { grid-template-columns:1fr 1fr; gap:10px 0; padding:10px 14px; } .strip > div { padding:0 12px; } .strip > div:nth-child(odd) { padding-left:0; border-left:0; } .strip .sv { font-size:24px; }
  .day-row { grid-template-columns:1fr 1fr; } .day-name { grid-column:1 / -1; }
  table { font-size:13px; } td, th { padding:7px 6px; }
}
@media (prefers-reduced-motion: reduce) { * { transition:none !important; } }
"""

ICONS = {
    "today": '<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>',
    "week": '<svg viewBox="0 0 24 24"><rect x="3" y="5" width="18" height="16" rx="2"/><path d="M3 10h18M8 3v4M16 3v4"/></svg>',
    "shifts": '<svg viewBox="0 0 24 24"><path d="M6 3h9l4 4v14H6z"/><path d="M14 3v5h5M9 13h6M9 17h6"/></svg>',
    "machines": '<svg viewBox="0 0 24 24"><path d="M3 17l5-6 4 4 4-7 5 5"/><path d="M3 21h18"/></svg>',
    "live": '<svg viewBox="0 0 24 24"><path d="M3 12h4l3-7 4 14 3-7h4"/></svg>',
    "prn": '<svg viewBox="0 0 24 24"><path d="M3 9l9-5 9 5v10H3z"/><path d="M3 9l9 5 9-5M12 14v5"/></svg>',
    "more": '<svg viewBox="0 0 24 24"><circle cx="5" cy="12" r="1.5"/><circle cx="12" cy="12" r="1.5"/><circle cx="19" cy="12" r="1.5"/></svg>',
}
NAV = [("today", "Today"), ("live", "Live"), ("week", "Week"), ("shifts", "Shifts"), ("machines", "Machines"), ("prn", "PRN Southeast"), ("more", "More")]

JS = r"""
(function () {
  const D = JSON.parse(document.getElementById("data").textContent);
  const $ = (s, r) => (r || document).querySelector(s), $$ = (s, r) => Array.from((r || document).querySelectorAll(s));
  const h = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
  const fmt = v => Math.round(v).toLocaleString("en-US");
  const compact = v => Math.abs(v) >= 1e6 ? (v / 1e6).toFixed(2) + "M" : Math.abs(v) >= 1e4 ? (v / 1e3).toFixed(1) + "K" : fmt(v);
  const money = (v, dp) => "$" + v.toLocaleString("en-US", { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const P = s => new Date(s + "T12:00:00");
  const iso = d => d.getFullYear() + "-" + String(d.getMonth() + 1).padStart(2, "0") + "-" + String(d.getDate()).padStart(2, "0");
  const addDays = (s, n) => { const d = P(s); d.setDate(d.getDate() + n); return iso(d); };
  const mondayOf = s => { const d = P(s); d.setDate(d.getDate() - (d.getDay() + 6) % 7); return iso(d); };
  const dow = s => (P(s).getDay() + 6) % 7;
  const fmtDay = (s, o) => P(s).toLocaleDateString("en-US", o || { weekday: "long", month: "short", day: "numeric" });
  const fmtShort = s => P(s).toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric" });
  const parseTs = s => { const [d, t] = s.split("T"); const [Y, M, Dd] = d.split("-").map(Number); const [hh, mm, ss] = (t || "0:0:0").split(":").map(Number); return new Date(Y, M - 1, Dd, hh, mm, ss || 0); };
  const clock = d => d.toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" });
  const pct = (cur, base) => base ? Math.round((cur - base) / base * 100) : null;
  const deltaHtml = (cur, base, what) => { const p = pct(cur, base); if (p === null) return ["", ""]; return [(p >= 0 ? "+" : "") + p + "% vs " + what + " (" + compact(base) + ")", p >= 0 ? "up" : "down"]; };
  const wdName = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"];
  const closures = new Set(D.closures || []);
  const WARN_SVG = '<svg aria-hidden="true" viewBox="0 0 24 24"><path d="M12 9v4M12 17h.01M10.3 3.9 2.3 18a2 2 0 0 0 1.7 3h16a2 2 0 0 0 1.7-3l-8-14.1a2 2 0 0 0-3.4 0z"/></svg>';
  let feedFailed = false;
  const DI = D.dates.map(s => ({ s, wk: mondayOf(s), dow: dow(s) }));
  const dateIdx = new Map(D.dates.map((s, i) => [s, i]));
  let live = null;

  // ---- aggregation over the embedded rows: [dateIdx, shiftIdx, machineIdx, lbs, mh, manh, cost]
  const shiftOk = (r, sh) => sh === "all" || D.shifts[r[1]] === sh;
  function acc() { return { lbs: 0, mh: 0, lbs_h: 0, cost: 0, lbs_c: 0, manh: 0 }; }
  function add(a, r) { a.lbs += r[3]; a.manh += r[5]; if (r[4] > 0) { a.mh += r[4]; a.lbs_h += r[3]; } if (r[6] > 0) { a.cost += r[6]; a.lbs_c += r[3]; } }
  function aggBy(pred, keyFn) { const out = new Map(); for (const r of D.rows) { if (!pred(r)) continue; const k = keyFn(r); let a = out.get(k); if (!a) { a = acc(); out.set(k, a); } add(a, r); } return out; }
  const byMachine = pred => aggBy(pred, r => D.machines[r[2]]);
  const sumLbs = pred => { let t = 0; for (const r of D.rows) if (pred(r)) t += r[3]; return t; };
  const dayLbs = (day, sh) => sumLbs(r => D.dates[r[0]] === day && shiftOk(r, sh));

  // ---- bales: cieTrade's count where it is believable for the weight, otherwise an estimate from the weight (est)
  const BALE = D.bale || { machines: [], lo: 500, hi: 2500, typ: {}, def: 1200 }, isBaler = m => BALE.machines.includes(m);
  function baleOf(m, lbs, units) {
    if (!isBaler(m) || !(lbs > 0)) return null;
    const per = units > 0 ? lbs / units : Infinity;
    return per >= BALE.lo && per <= BALE.hi ? { n: units, est: false } : { n: lbs / (BALE.typ[m] || BALE.def), est: true };
  }
  const baleSum = list => { let n = 0, est = false, any = false; list.forEach(b => { if (!b) return; any = true; n += b.n; est = est || b.est; }); return any ? { n, est } : null; };
  const baleTxt = b => (b.est ? "≈" : "") + fmt(b.n) + " bale" + (Math.round(b.n) === 1 ? "" : "s");
  function balesBy(pred, keyFn) {                       // each shift-day row judged on its own, then added up
    const out = new Map(); for (const r of D.rows) { const m = D.machines[r[2]]; if (!isBaler(m) || !pred(r)) continue; const b = baleOf(m, r[3], r[7] || 0); if (!b) continue; const k = keyFn(r), a = out.get(k); out.set(k, a ? { n: a.n + b.n, est: a.est || b.est } : b); } return out;
  }
  const baleNote = "≈ means the bale count was not entered in cieTrade for that shift, so it is estimated from the weight";

  // ---- shared widgets
  function seg(el, options, active, onPick) {
    el.replaceChildren(...options.map(([k, lab]) => { const b = document.createElement("button"); b.className = "seg-btn" + (k === active ? " active" : ""); b.type = "button"; b.dataset.k = k; b.textContent = lab;
      b.addEventListener("click", () => { $$(".seg-btn", el).forEach(x => x.classList.toggle("active", x === b)); onPick(k); }); return b; }));
  }
  function pager(el, options, value, onPick) {          // options: [[value, label]] newest first
    el.replaceChildren();
    const prev = document.createElement("button"), next = document.createElement("button"), sel = document.createElement("select");
    prev.type = next.type = "button"; prev.textContent = "‹"; next.textContent = "›"; prev.setAttribute("aria-label", "Earlier"); next.setAttribute("aria-label", "Later"); sel.className = "sel";
    options.forEach(([v, lab]) => { const o = document.createElement("option"); o.value = v; o.textContent = lab; if (v === value) o.selected = true; sel.appendChild(o); });
    const i = options.findIndex(o => o[0] === value); next.disabled = i <= 0; prev.disabled = i < 0 || i >= options.length - 1;
    prev.addEventListener("click", () => onPick(options[i + 1][0])); next.addEventListener("click", () => onPick(options[i - 1][0]));
    sel.addEventListener("change", () => onPick(sel.value));
    el.append(prev, sel, next);
  }
  const tip = $("#tip");
  function showTip(ev, title, rows) {
    tip.replaceChildren(); const b = document.createElement("b"); b.textContent = title; tip.appendChild(b);
    rows.forEach(([k, v]) => { const row = document.createElement("div"); row.className = "r"; const a = document.createElement("span"); a.textContent = k; const c = document.createElement("span"); c.textContent = v; row.append(a, c); tip.appendChild(row); });
    tip.style.display = "block"; const tw = tip.offsetWidth, th = tip.offsetHeight;
    tip.style.left = Math.min(ev.clientX + 14, innerWidth - tw - 8) + "px"; tip.style.top = Math.max(8, ev.clientY - th - 14) + "px";
  }
  const hideTip = () => { tip.style.display = "none"; };
  const leaveTip = ev => { if (ev.pointerType !== "touch") hideTip(); };   // a touch "leaves" right after the tap; keep the tip until the next tap
  document.addEventListener("pointerdown", ev => { if (!ev.target.closest(".bar-seg, svg.facet, svg.stack")) hideTip(); });
  const swatch = m => '<span class="sw" style="background:' + h(D.colors[m] || "#4a3aa7") + '"></span>';
  const name = m => D.names[m] || m;
  const rank = m => { const i = D.machines.indexOf(m); return i < 0 ? 1e9 : i; };   // the fixed reading order from the data
  const byOrder = key => (a, b) => rank(key(a)) - rank(key(b));
  const shiftOptions = [["all", "All shifts"], ["1st", "1st"], ["2nd", "2nd"], ["3rd", "3rd"]];
  const SHIFT_ORDER = ["1st", "2nd", "3rd"], SHADE = { "1st": 1, "2nd": 0.72, "3rd": 0.46, other: 0.28 };
  const shiftWord = sh => sh === "all" ? "all shifts" : sh + " shift";

  // ---- Today
  const T = { day: D.data_through, shift: "all", userSet: false };
  function dayOptions() {
    const ds = D.dates.slice().reverse().filter(s => s <= D.today);
    if (live && !ds.includes(live.day)) ds.unshift(live.day);
    return ds.slice(0, 40).map(s => [s, (s === (live && live.day) ? "Today · " : "") + fmtShort(s)]);
  }
  function normalFor(day, sh) {                        // same weekday, the 4 most recent occurrences before `day` with rows
    const wd = dow(day), lo = addDays(day, -35);
    const days = [...new Set(DI.filter(x => x.s < day && x.s >= lo && x.dow === wd).map(x => x.s))].sort().slice(-4);
    if (!days.length) return { n: 0, per: new Map(), total: 0 };
    const set = new Set(days), per = byMachine(r => set.has(D.dates[r[0]]) && shiftOk(r, sh));
    let total = 0; per.forEach((a, m) => { a.lbs /= days.length; total += a.lbs; });
    return { n: days.length, per, total };
  }
  function renderToday() {
    const day = T.day, sh = T.shift, isLive = !!(live && day === live.day);
    pager($("#todayPager"), dayOptions(), day, v => { T.day = v; T.userSet = true; renderToday(); });
    // per-machine pounds for the day
    let per;
    if (isLive) { per = new Map(live.machines.map(m => [m.m, { lbs: sh === "all" ? m.lbs : (m.by_shift[sh] || 0), by: m.by_shift, flag: m.flag, quiet: m.quiet_min }])); }
    else {
      per = byMachine(r => D.dates[r[0]] === day && shiftOk(r, sh));
      const ps = aggBy(r => D.dates[r[0]] === day && shiftOk(r, sh), r => D.machines[r[2]] + "|" + D.shifts[r[1]]);
      per.forEach((a, m) => { a.by = {}; ps.forEach((v, k) => { if (k.startsWith(m + "|")) a.by[k.split("|")[1]] = v.lbs; }); });
    }
    // bales per baler and shift: the live feed's count today, the embedded rows otherwise
    const bl = new Map();
    if (isLive) live.machines.forEach(m => { if (!isBaler(m.m)) return; const o = {}; Object.keys(m.by_shift || {}).forEach(k => { if (sh === "all" || k === sh) { const b = baleOf(m.m, m.by_shift[k], (m.units_by_shift || {})[k] || 0); if (b) o[k] = b; } }); bl.set(m.m, o); });
    else balesBy(r => D.dates[r[0]] === day && shiftOk(r, sh), r => D.machines[r[2]] + "|" + D.shifts[r[1]]).forEach((b, k) => { const [m, s] = k.split("|"); if (!bl.has(m)) bl.set(m, {}); bl.get(m)[s] = b; });
    const baleDay = m => baleSum(Object.values(bl.get(m) || {}));
    const norm = normalFor(day, sh);
    const ms = [...per.entries()].filter(([, a]) => a.lbs > 0).sort(byOrder(x => x[0]));
    let max = 1; ms.forEach(([m, a]) => { max = Math.max(max, a.lbs, (norm.per.get(m) || {}).lbs || 0); });
    const total = ms.reduce((t, [, a]) => t + a.lbs, 0);
    $("#todayTitle").textContent = "Pounds by machine · " + fmtDay(day) + (isLive ? " so far" : "") + (sh === "all" ? "" : " · " + sh + " shift");
    $("#todayMeta").textContent = isLive ? (live.current_shift ? live.current_shift + " shift on now · " : "") + "as of " + clock(parseTs(live.generated)) : (day === D.data_through ? "last complete production day" : "");
    const bars = $("#todayBars");
    if (!ms.length) { bars.innerHTML = '<div class="empty">' + (closures.has(day) ? "Plant closed." : "Nothing booked" + (sh === "all" ? "" : " to the " + sh + " shift") + (isLive ? " yet." : " this day.")) + '</div>'; }
    else bars.innerHTML = ms.map(([m, a]) => { const nv = (norm.per.get(m) || {}).lbs || 0; const p = pct(a.lbs, nv);
      const col = h(D.colors[m] || "#4a3aa7"), bd = baleDay(m);
      let fill;
      if (sh === "all") {                                 // one segment per shift, the same hue in three shades, a 2px surface gap between
        const segs = SHIFT_ORDER.map(k => [k, Math.max(0, (a.by || {})[k] || 0)]).filter(([, v]) => v > 0);
        const other = a.lbs - segs.reduce((t, [, v]) => t + v, 0);
        if (other > 0.5) segs.push(["other", other]);
        let left = 0;
        fill = segs.map(([k, v], i) => { const w = 100 * v / max, html = '<div class="bar-seg" style="left:' + left.toFixed(2) + '%;width:' + w.toFixed(2) + '%;background:' + col + ';opacity:' + SHADE[k] + '" data-lbs="' + Math.round(v) + '"' + ((bl.get(m) || {})[k] ? ' data-bales="' + h(baleTxt(bl.get(m)[k])) + '"' : "") + (i === segs.length - 1 ? ' data-end="1"' : "") + '><span>' + (k === "other" ? "" : k) + '</span></div>'; left += w; return html; }).join("");
      } else fill = '<div class="bar-fill" style="width:' + (100 * a.lbs / max).toFixed(1) + '%;background:' + col + '"></div>';
      return '<div class="bar-row" data-lbs="' + Math.round(a.lbs) + '">' + swatch(m) + '<span class="bar-name">' + h(name(m)) + '</span><div class="bar-track">' + fill
        + (nv ? '<div class="bar-norm" style="left:' + (100 * nv / max).toFixed(1) + '%" title="normal ' + fmt(nv) + '"></div>' : "") + '</div>'
        + '<span class="bar-val">' + fmt(a.lbs) + (p === null ? "" : '<small class="' + (p >= 0 ? "up" : "down") + '">' + (p >= 0 ? "+" : "") + p + '%</small>') + '</span>'
        + (bd ? '<div class="bar-sub">' + h(baleTxt(bd)) + (bd.n >= 0.5 ? " · " + fmt(a.lbs / bd.n) + " lbs a bale" + (bd.est ? " assumed" : "") : "") + '</div>' : "")
        + (a.flag ? '<div class="bar-sub warn">quiet ' + a.quiet + ' min</div>' : "") + '</div>'; }).join("");
    $$(".bar-seg", bars).forEach(el => {
      const lab = el.firstChild; lab.style.visibility = el.clientWidth >= lab.scrollWidth + 12 ? "" : "hidden";
      const row = el.closest(".bar-row"), mname = row.querySelector(".bar-name").textContent, dayLbs = +row.dataset.lbs;
      const shiftName = lab.textContent || "other", lbsSeg = +el.dataset.lbs;
      const on = ev => { ev.stopPropagation(); showTip(ev, mname + " · " + shiftName + " shift", [["Pounds", fmt(lbsSeg)]].concat(el.dataset.bales ? [["Bales", el.dataset.bales]] : [], [["Share of the day", Math.round(100 * lbsSeg / Math.max(dayLbs, 1)) + "%"], ["Machine total", fmt(dayLbs)]])); };
      el.addEventListener("pointermove", on); el.addEventListener("pointerdown", on); el.addEventListener("pointerleave", leaveTip);
    });
    // the clock's corrections for this day: entries credited to another shift than the job's tag, weekend work
    const fl = isLive ? (live.flags || []).map(f => ({ machine: f.m, from_shift: f.from_shift, shift: f.to_shift, kind: "reassigned", lbs: f.lbs, first: f.first, last: f.last }))
                      : D.flags.filter(f => f.date === day && (sh === "all" || f.shift === sh || f.from_shift === sh));
    const hm = t => new Date(t).toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" });
    $("#todayFlags").innerHTML = fl.map(f => '<li>' + WARN_SVG + '<span>' + (f.kind === "reassigned"
      ? '<b>' + h(name(f.machine)) + '</b>: ' + fmt(f.lbs) + ' lbs entered on the ' + h(f.from_shift) + '-shift job at ' + h(hm(f.first) === hm(f.last) ? hm(f.last) : hm(f.first) + "–" + hm(f.last)) + ', during ' + h(f.shift) + ' shift hours; counted as ' + h(f.shift) + '.'
      : f.kind === "changeover"
      ? '<b>' + h(name(f.machine)) + '</b>: ' + fmt(f.lbs) + ' lbs entered on job ' + h(f.job) + ' at ' + h(hm(f.first) === hm(f.last) ? hm(f.last) : hm(f.first) + "–" + hm(f.last)) + ', after another job took over the line; counted on the ' + h(f.shift) + ' shift.'
      : '<b>' + h(name(f.machine)) + '</b>: ' + fmt(f.lbs) + ' lbs of ' + h(f.kind) + ' work on the ' + h(f.shift) + ' shift, kept on this day; no End of Shift report expected.') + '</span></li>').join("");
    // one-line key under the bars; the Guillotine rule behind a disclosure
    $("#todayKey").innerHTML = !ms.length ? "" : (norm.n ? '<span><i class="k-tick"></i>normal ' + wdName[dow(day)] + ' for the machine, with the difference beside the value</span>' : '<span>No earlier ' + wdName[dow(day)] + 's to compare against</span>')
      + (sh === "all" ? '<span><i class="k-sh"></i><i class="k-sh" style="opacity:.72"></i><i class="k-sh" style="opacity:.46"></i>1st · 2nd · 3rd</span>' : "")
      + (ms.some(([m]) => (baleDay(m) || {}).est) ? '<span>' + baleNote + '</span>' : "")
      + '<details><summary>How Guillotine is counted</summary>Guillotine books rolls in rather than pounds out, so its rolls count as its output; the normal day is the average of the last ' + (norm.n || 4) + ' ' + wdName[dow(day)] + 's with data.</details>';
    // status strip
    const wk = mondayOf(day), lwEnd = addDays(day, -7), lw = mondayOf(lwEnd);
    const wtdData = sumLbs(r => DI[r[0]].wk === wk && D.dates[r[0]] <= day && D.dates[r[0]] !== (isLive ? day : "") && shiftOk(r, sh));
    const wtd = wtdData + (isLive ? total : 0), lastWk = sumLbs(r => DI[r[0]].wk === lw && D.dates[r[0]] <= lwEnd && shiftOk(r, sh));
    const days = dow(day) + 1;
    const [tsub, ttone] = deltaHtml(total, norm.total, "a normal " + wdName[dow(day)]);
    const [wsub, wtone] = deltaHtml(wtd, lastWk, "last week here");
    const filed = D.reports.filter(r => r.date === day);
    const by = s => (filed.find(r => r.shift === s) || {}).by;
    const nFiled = ["1st", "2nd", "3rd"].filter(s => by(s)).length;
    const fsub = ["1st", "2nd", "3rd"].map(s => by(s) ? s + " " + h(by(s)) : s + ' <span class="warn">missing</span>').join(" · ");
    const open = ["1st", "2nd", "3rd"].filter(s => !by(s));
    const cell = (label, value, sub, tone) => '<div><div class="sl">' + label + '</div><div class="sv">' + value + '</div>' + (sub ? '<div class="ss ' + (tone || "") + '">' + sub + '</div>' : "") + '</div>';
    let feed;
    if (live) {
      const age = Math.max(0, Math.round((Date.now() - parseTs(live.generated)) / 60000)), state = !live.poll_ok ? "down" : age > 30 ? "stale" : "ok";
      feed = cell("cieTrade feed", '<span class="dot ' + state + '"></span><span class="small">' + (age < 1 ? "just now" : age + " min ago") + '</span>',
        state === "down" ? "cieTrade unavailable since " + h(clock(parseTs(live.api_down_since || live.last_poll))) : (live.current_shift ? live.current_shift + " shift on now" : "no shift scheduled") + (isLive ? "" : " · showing " + h(fmtDay(day, { weekday: "short", month: "short", day: "numeric" }))), state === "down" ? "warn" : "");
    } else feed = cell("cieTrade feed", '<span class="dot off"></span><span class="small">' + (feedFailed ? "unavailable" : "connecting") + '</span>', feedFailed ? "showing the last rebuild, polled " + h(String(D.last_poll || "").slice(11, 16)) : "", feedFailed ? "warn" : "");
    $("#todayStrip").innerHTML = cell("Plant · " + shiftWord(sh) + (isLive ? " · so far" : ""), fmt(total) + ' <span class="unit">lbs</span>', tsub, ttone)
      + cell("Week to date · " + days + " day" + (days === 1 ? "" : "s"), fmt(wtd), wsub, wtone)
      + cell("Shift reports · " + fmtDay(day, { weekday: "long" }), nFiled + ' <span class="unit">of 3 filed</span>', nFiled === 3 ? "all three in" : open.join(", ") + " open", nFiled === 3 ? "up" : "warn")
      + feed;
  }
  const LV = { all: false };
  function expectedFrac(normal, mins) {                 // share of a normal day done by this minute: each shift at an even pace, weighted by its normal pounds
    const sh = D.shift_hours || { "1st": [6, 14], "2nd": [14, 22], "3rd": [22, 30] }, start = sh["1st"][0], tot = Object.values(normal.shifts || {}).reduce((a, b) => a + b, 0);
    if (!tot) return Math.max(0, Math.min(1, mins / 1440));
    let done = 0; Object.entries(sh).forEach(([k, [a, b]]) => { const s0 = (a - start) * 60, s1 = (b - start) * 60; done += (normal.shifts[k] || 0) * Math.max(0, Math.min(1, (mins - s0) / (s1 - s0))); });
    return done / tot;
  }
  function paceOf(L) {                                   // where a normal weekday would be at this minute
    const normal = D.normals[String(dow(L.day))], mins = Math.max(0, Math.min(1440, (parseTs(L.generated) - parseTs(L.day_start)) / 60000));
    if (!normal || !normal.total) return { normal: 0, frac: 0, projected: null, expected: 0 };
    const frac = expectedFrac(normal, mins);
    return { normal: normal.total, frac, projected: frac >= 0.1 ? L.lbs_today / frac : null, expected: normal.total * frac };
  }
  function renderLive() {
    const L = live;
    if (!L) { $("#liveHeroSub").textContent = "live feed unavailable; the poller publishes it every 10 minutes"; return; }
    const age = Math.max(0, Math.round((Date.now() - parseTs(L.generated)) / 60000));
    const state = !L.poll_ok ? "down" : age > 30 ? "stale" : "ok";
    $("#liveHeroLabel").innerHTML = "Pounds so far · " + h(fmtDay(L.day)) + (L.weekend ? " (weekend)" : "") + ' <span class="dot ' + state + '" aria-label="' + state + '"></span>';
    $("#liveHeroValue").textContent = fmt(L.lbs_today);
    $("#liveHeroSub").textContent = (L.current_shift ? L.current_shift + " shift on now · " : "") + "as of " + clock(parseTs(L.generated)) + " · " + L.open_jobs + " open jobs, " + fmt(L.open_lbs) + " lbs not yet posted"
      + (state === "down" ? " · ⚠ cieTrade unavailable since " + clock(parseTs(L.api_down_since || L.last_poll)) : state === "stale" ? " · ⚠ feed is " + age + " min old" : "");
    renderLiveTiles(L);
    const pace = paceOf(L);
    $("#liveTitle").textContent = compact(L.lbs_today) + " lbs by " + clock(parseTs(L.generated)) + (pace.projected ? ", on course for " + compact(pace.projected) : "");
    $("#liveMeta").textContent = (pace.normal ? "a normal " + wdName[dow(L.day)] + " is " + compact(pace.normal) + " · " : "") + "polled " + clock(parseTs(L.last_poll)) + " · " + L.polls_today + " polls today";
    if (!$("#liveChart").clientWidth) return;                        // not on screen: drawn when the tab opens
    renderLiveChart(L);
    const feed = $("#liveFeed"); feed.replaceChildren();
    $("#liveFeedTitle").textContent = "Latest changes (" + L.changes_today + " today)";
    {
      const all = L.changes || [], shown = LV.all ? all : all.slice(0, 8);
      shown.forEach(c => {
        const li = document.createElement("li"); const t = document.createElement("span"); t.className = "t"; t.textContent = clock(parseTs(c.t1));
        const w = document.createElement("span"); w.textContent = name(c.m) + (c.s ? " · " + c.s : "") + (c.units ? " · " + (c.units > 0 ? "+" : "") + c.units + (isBaler(c.m) ? " bale" + (Math.abs(c.units) === 1 ? "" : "s") : " units") : "");
        const v = document.createElement("span"); v.className = "v" + (c.lbs < 0 ? " neg" : ""); v.textContent = (c.lbs > 0 ? "+" : "") + fmt(c.lbs) + " lbs";
        li.append(t, w, v); feed.appendChild(li); });
      if (!all.length) { const li = document.createElement("li"); li.className = "empty"; li.textContent = "Nothing entered yet this production day."; feed.appendChild(li); }
      if (all.length > 8) { const li = document.createElement("li"); li.className = "more"; const b = document.createElement("button"); b.type = "button"; b.className = "seg-btn"; b.textContent = LV.all ? "Show the latest 8" : "Show all " + all.length; b.addEventListener("click", () => { LV.all = !LV.all; renderLive(); }); li.appendChild(b); feed.appendChild(li); }
    }
  }
  function renderLiveTiles(L) {                          // one tile per machine: pounds today, split by shift
    const box = $("#liveTiles"); box.replaceChildren();
    const ms = (L.machines || []).slice().sort(byOrder(m => m.m));
    if (!ms.length) { const t = document.createElement("div"); t.className = "tile empty"; t.textContent = "Nothing entered yet this production day."; box.appendChild(t); return; }
    ms.forEach(m => {
      const t = document.createElement("div"); t.className = "tile";
      const n = document.createElement("div"); n.className = "tn";
      const sw = document.createElement("span"); sw.className = "sw"; sw.style.background = D.colors[m.m] || "#4a3aa7"; n.append(sw, name(m.m));
      const v = document.createElement("div"); v.className = "tv"; v.textContent = fmt(m.lbs);
      const u = document.createElement("span"); u.className = "unit"; u.textContent = "lbs"; v.appendChild(u);
      const s = document.createElement("div"); s.className = "ts";
      const parts = SHIFT_ORDER.filter(k => m.by_shift && m.by_shift[k]).map(k => k + "\u00a0" + fmt(m.by_shift[k]));
      const tb = baleSum(Object.keys(m.by_shift || {}).map(k => baleOf(m.m, m.by_shift[k], (m.units_by_shift || {})[k] || 0)));
      if (tb) parts.unshift(baleTxt(tb).replace(" ", "\u00a0"));
      parts.push("last\u00a0" + clock(parseTs(m.last_change)).replace(" ", "\u00a0"));
      s.textContent = parts.join(" · ");                                   // each part wraps as a whole
      t.append(n, v, s);
      if (m.flag) { const f = document.createElement("div"); f.className = "tf"; f.textContent = "quiet " + m.quiet_min + " min"; t.appendChild(f); }
      box.appendChild(t);
    });
  }
  function renderLiveChart(L) {
    // today's plant total through the production day as a step line, yesterday's as a faint trace
    const machines = Object.keys(L.series || {});
    const mins = [...new Set(machines.flatMap(m => L.series[m].map(p => p[0])))].sort((a, b) => a - b);
    const plant = mins.map(mn => [mn, machines.reduce((t, m) => { let v = 0; for (const p of L.series[m]) { if (p[0] <= mn) v = p[1]; } return t + v; }, 0)]);
    const yest = (L.yesterday && L.yesterday.lbs > 0 && L.yesterday.total && L.yesterday.total.length > 1) ? L.yesterday.total : [];   // a Sunday "yesterday" is just noise
    const host = $("#liveChart"); host.replaceChildren();
    const width = Math.max(300, host.clientWidth || 560), height = 190, left = 8, right = 92, top = 20, bottom = 22, pw = width - left - right, ph = height - top - bottom;
    const dayStart = parseTs(L.day_start), nowMin = Math.max(0, Math.min(1440, Math.round((Date.now() - dayStart) / 60000)));
    const vmax = Math.max(1, ...plant.map(p => p[1]), ...yest.map(p => p[1])) * 1.08;
    const x = mn => left + pw * mn / 1440, y = v => top + ph - ph * v / vmax;
    const path = pts => pts.map((p, i) => (i ? "L" : "M") + x(p[0]).toFixed(1) + "," + y(p[1]).toFixed(1)).join(" ");
    const sh = L.shift_hours || { "1st": [6, 14], "2nd": [14, 22], "3rd": [22, 30] }, start = sh["1st"][0];
    const hm = hr => { const d = new Date(2000, 0, 1, hr % 24); return d.toLocaleTimeString("en-US", { hour: "numeric" }).replace(" ", "").toLowerCase(); };
    let s = '<svg class="live" viewBox="0 0 ' + width + " " + height + '" role="img" aria-label="Pounds through the production day">';
    const labelYs = [plant.length ? y(plant[plant.length - 1][1]) : null, yest.length ? y(yest[yest.length - 1][1]) : null].filter(v => v !== null);
    [vmax * 0.5, vmax * 0.9].forEach(g => { s += '<line x1="' + left + '" x2="' + (left + pw) + '" y1="' + y(g).toFixed(1) + '" y2="' + y(g).toFixed(1) + '" class="grid"/>';
      if (labelYs.every(v => Math.abs(v - y(g)) > 12)) s += '<text x="' + (left + pw + 4) + '" y="' + (y(g) + 3).toFixed(1) + '" class="tick">' + compact(g) + '</text>'; });   // the end labels win the gutter
    Object.entries(sh).forEach(([k, [a, b]]) => { const xa = x((a - start) * 60), xb = x((b - start) * 60);
      s += '<line x1="' + xa.toFixed(1) + '" x2="' + xa.toFixed(1) + '" y1="' + top + '" y2="' + (top + ph) + '" class="band"/>';
      s += '<text x="' + ((xa + xb) / 2).toFixed(1) + '" y="' + (top - 7) + '" class="tick" text-anchor="middle">' + k + '</text>';
      s += '<text x="' + xa.toFixed(1) + '" y="' + (height - 6) + '" class="tick" text-anchor="' + (a === start ? "start" : "middle") + '">' + hm(a) + '</text>'; });
    s += '<text x="' + (left + pw).toFixed(1) + '" y="' + (height - 6) + '" class="tick" text-anchor="end">' + hm(start + 24) + '</text>';
    s += '<line x1="' + left + '" x2="' + (left + pw) + '" y1="' + y(0).toFixed(1) + '" y2="' + y(0).toFixed(1) + '" class="axis"/>';
    if (yest.length) s += '<path d="' + path(yest) + '" class="yest"/><text x="' + (left + pw + 4) + '" y="' + (y(yest[yest.length - 1][1]) + 4).toFixed(1) + '" class="ylab">yesterday ' + compact(yest[yest.length - 1][1]) + '</text>';
    if (plant.length) {
      const last = plant[plant.length - 1], pts = plant.concat([[Math.max(last[0], nowMin), last[1]]]);
      s += '<line x1="' + x(nowMin).toFixed(1) + '" x2="' + x(nowMin).toFixed(1) + '" y1="' + top + '" y2="' + (top + ph) + '" class="now"/>';
      s += '<path d="' + path(pts) + '" class="today"/><circle cx="' + x(nowMin).toFixed(1) + '" cy="' + y(last[1]).toFixed(1) + '" r="4.5" class="end"/>';
      let ly = y(last[1]) + 4; if (yest.length && Math.abs(ly - (y(yest[yest.length - 1][1]) + 4)) < 13) ly = y(yest[yest.length - 1][1]) + 4 - 13;
      s += '<text x="' + (left + pw + 4) + '" y="' + ly.toFixed(1) + '" class="endlab">today ' + compact(last[1]) + '</text>';
    } else s += '<text x="' + (left + pw / 2) + '" y="' + (top + ph / 2) + '" class="tick" text-anchor="middle">Nothing entered yet this production day</text>';
    s += "</svg>";
    host.innerHTML = s;
    $("#liveLegend").innerHTML = '<span><i class="key today"></i>Today, all machines</span>' + (yest.length ? '<span><i class="key yest"></i>Yesterday (' + fmt(L.yesterday.lbs) + ' lbs)</span>' : "");
  }

  // ---- Week
  const allWeeks = [...new Set(DI.map(x => x.wk))]; const curWeek = mondayOf(D.today); if (!allWeeks.includes(curWeek)) allWeeks.push(curWeek); allWeeks.sort();
  const weekLabel = wk => "Week of " + fmtDay(wk, { month: "short", day: "numeric" }) + (wk === curWeek ? " (this week)" : "");
  const weekOptions = allWeeks.slice().reverse().map(wk => [wk, weekLabel(wk)]);
  const W = { wk: curWeek, shift: "all" };
  function roundTop(x, y, w, hh, r) { r = Math.min(r, hh / 2, w / 2); return "M" + x + "," + (y + hh) + "V" + (y + r) + "a" + r + "," + r + " 0 0 1 " + r + ",-" + r + "H" + (x + w - r) + "a" + r + "," + r + " 0 0 1 " + r + "," + r + "V" + (y + hh) + "Z"; }
  function renderWeek() {
    const wk = W.wk, sh = W.shift, end = addDays(wk, 6);
    pager($("#weekPager"), weekOptions, wk, v => { W.wk = v; renderWeek(); });
    const inWeek = r => DI[r[0]].wk === wk && shiftOk(r, sh);
    const perDay = aggBy(inWeek, r => D.dates[r[0]] + "|" + D.machines[r[2]]);
    const perShift = aggBy(inWeek, r => D.dates[r[0]] + "|" + D.machines[r[2]] + "|" + D.shifts[r[1]]);
    const pieces = (d, m) => {                          // the machine's day split by shift, for the shaded sub-segments
      if (sh !== "all") return [[sh, val(d, m)]];
      const out = SHIFT_ORDER.map(k => [k, (perShift.get(d + "|" + m + "|" + k) || {}).lbs || 0]).filter(([, v]) => v > 0);
      const other = val(d, m) - out.reduce((t, [, v]) => t + v, 0); if (other > 0.5) out.push(["other", other]);
      return out;
    };
    const days = [0, 1, 2, 3, 4, 5, 6].map(i => addDays(wk, i)).filter((d, i) => i < 5 || [...perDay.keys()].some(k => k.startsWith(d)));
    const val = (d, m) => (perDay.get(d + "|" + m) || {}).lbs || 0;
    const totals = days.map(d => D.machines.reduce((t, m) => t + val(d, m), 0));
    const total = totals.reduce((a, b) => a + b, 0);
    const machines = D.machines.filter(m => days.some(d => val(d, m) > 0));
    // 4-week average working day for this shift
    const prior = new Set(allWeeks.filter(x => x < wk).slice(-4));
    const pd = aggBy(r => prior.has(DI[r[0]].wk) && DI[r[0]].dow < 5 && shiftOk(r, sh), r => D.dates[r[0]]);
    let avg = 0; if (pd.size) { let t = 0; pd.forEach(a => { t += a.lbs; }); avg = t / pd.size; }
    // comparison
    const upto = wk === curWeek ? (live ? live.day : D.data_through) : end, lastUpto = addDays(upto, -7), lw = addDays(wk, -7);
    const lastLbs = sumLbs(r => DI[r[0]].wk === lw && D.dates[r[0]] <= lastUpto && shiftOk(r, sh));
    const [csub, ctone] = deltaHtml(total, lastLbs, wk === curWeek ? "last week at this point" : "the week before");
    $("#weekTitle").textContent = (wk === curWeek ? "This week the plant is at " : "The week of " + fmtDay(wk, { month: "short", day: "numeric" }) + " came to ") + compact(total) + " lbs" + (sh === "all" ? "" : " on the " + sh + " shift");
    $("#weekMeta").innerHTML = (csub ? '<span class="' + ctone + '">' + h(csub) + '</span> · ' : "") + "the rule is the 4-week average working day";
    $("#weekLegend").innerHTML = machines.map(m => "<span>" + swatch(m) + h(name(m)) + "</span>").join("")
      + (sh === "all" && machines.length ? '<span class="shades"><i style="opacity:1"></i><i style="opacity:.72"></i><i style="opacity:.46"></i>1st · 2nd · 3rd, bottom to top</span>' : "");
    // stacked columns
    const chart = $("#weekChart"); chart.replaceChildren();          // measure the empty box: the old chart must not prop the width open
    const width = Math.max(300, chart.clientWidth || 560), height = 220, left = 8, right = 8, top = 26, bottom = 22, pw = width - left - right, ph = height - top - bottom, gap = 2;
    const vmax = Math.max(1, ...totals, avg) * 1.08, y = v => top + ph - ph * v / vmax, band = pw / days.length, bw = Math.min(32, Math.round(band * 0.6));
    let s = '<svg class="stack" viewBox="0 0 ' + width + " " + height + '" role="img" aria-label="Pounds by day and machine">';
    s += '<line x1="' + left + '" x2="' + (left + pw) + '" y1="' + y(0).toFixed(1) + '" y2="' + y(0).toFixed(1) + '" class="axis"/>';
    days.forEach((d, i) => {
      const cx = left + band * (i + 0.5), x = cx - bw / 2; let cum = 0;
      const stackM = machines.filter(m => val(d, m) > 0);
      stackM.forEach((m, k) => { const mv = val(d, m), ps = pieces(d, m), topM = k === stackM.length - 1, yTop = y(cum + mv), yBot = y(cum), col = h(D.colors[m]);
        ps.forEach(([shift, v], j) => { const last = topM && j === ps.length - 1, y1 = y(cum + v), y0 = y(cum); const hh = Math.max(0, y0 - y1 - (last ? 0 : (j === ps.length - 1 ? gap : 1)));
          const shape = last ? '<path d="' + roundTop(x, y1, bw, hh, 4) + '"' : '<rect x="' + x + '" y="' + y1.toFixed(1) + '" width="' + bw + '" height="' + hh.toFixed(1) + '"';
          s += shape + ' class="seg" fill="' + col + '" fill-opacity="' + (SHADE[shift] || 1) + '" data-m="' + h(m) + '" data-s="' + h(shift) + '" data-d="' + d + '" data-v="' + v + '" data-mv="' + mv + '" data-t="' + totals[i] + '"/>'; cum += v; });
        // one outline per machine, around all its shift pieces, so the machine reads as a block and the shades read inside it
        const oh = Math.max(0, yBot - yTop - (topM ? 0 : gap) - 1), oy = yTop + 0.5, ox = x + 0.5, ow = bw - 1;
        if (sh === "all" && ps.length > 1 && oh > 2) s += (topM ? '<path d="' + roundTop(ox, oy, ow, oh, 3.5) + '"' : '<rect x="' + ox + '" y="' + oy.toFixed(1) + '" width="' + ow + '" height="' + oh.toFixed(1) + '"') + ' class="outline" stroke="' + col + '"/>'; });
      if (totals[i] > 0) s += '<text x="' + cx.toFixed(1) + '" y="' + (y(totals[i]) - 5).toFixed(1) + '" class="val" text-anchor="middle">' + compact(totals[i]) + '</text>';
      s += '<text x="' + cx.toFixed(1) + '" y="' + (height - 6) + '" class="tick" text-anchor="middle">' + fmtDay(d, { weekday: "short", day: "numeric" }) + '</text>';
    });
    if (avg > 0) s += '<line x1="' + left + '" x2="' + (left + pw) + '" y1="' + y(avg).toFixed(1) + '" y2="' + y(avg).toFixed(1) + '" class="rule"/><text x="' + (left + pw) + '" y="' + (y(avg) - 4).toFixed(1) + '" class="rule-lab" text-anchor="end">4-wk average day ' + compact(avg) + '</text>';
    if (!total) s += '<text x="' + (left + pw / 2) + '" y="' + (top + ph / 2) + '" class="muted" text-anchor="middle">Nothing booked' + (sh === "all" ? "" : " to the " + sh + " shift") + ' this week</text>';
    s += "</svg>";
    chart.innerHTML = s;
    $$(".seg", chart).forEach(el => { const on = ev => showTip(ev, name(el.dataset.m) + (sh === "all" ? " · " + el.dataset.s + " shift" : "") + " · " + fmtShort(el.dataset.d),
      sh === "all" ? [["Pounds", fmt(el.dataset.v)], ["Machine, all shifts", fmt(el.dataset.mv)], ["Day total", fmt(el.dataset.t)]] : [["Pounds", fmt(el.dataset.v)], ["Day total", fmt(el.dataset.t)]]);
      el.addEventListener("pointermove", on); el.addEventListener("pointerdown", on); el.addEventListener("pointerleave", leaveTip); });
    // table
    const wb = balesBy(inWeek, r => D.dates[r[0]] + "|" + D.machines[r[2]]);          // bales per baler and day
    const bcell = b => b ? '<small class="bl">' + h(baleTxt(b)) + '</small>' : "";
    const rows = machines.map(m => ({ m, days: days.map(d => val(d, m)), total: days.reduce((t, d) => t + val(d, m), 0), bales: days.map(d => wb.get(d + "|" + m) || null) }));
    const anyEst = rows.some(r => r.bales.some(b => b && b.est));
    $("#weekTable").innerHTML = !rows.length ? '<div class="empty">Nothing booked' + (sh === "all" ? "" : " to the " + sh + " shift") + ' this week.</div>'
      : '<div class="table-wrap"><table><thead><tr><th>Machine</th>' + days.map(d => '<th class="num">' + fmtDay(d, { weekday: "short", day: "numeric" }) + '</th>').join("") + '<th class="num">Week</th></tr></thead><tbody>'
        + rows.map(r => '<tr><td class="mname">' + swatch(r.m) + h(name(r.m)) + '</td>' + r.days.map((v, i) => '<td class="num">' + (v ? fmt(v) : '<span class="muted">–</span>') + bcell(r.bales[i]) + '</td>').join("") + '<td class="num total">' + fmt(r.total) + bcell(baleSum(r.bales)) + '</td></tr>').join("")
        + '</tbody><tfoot><tr><td>Plant</td>' + totals.map(v => '<td class="num">' + (v ? fmt(v) : "") + '</td>').join("") + '<td class="num total">' + fmt(total) + '</td></tr></tfoot></table></div>' + (anyEst ? '<div class="card-foot">' + baleNote + '.</div>' : "");
  }

  // ---- PRN Southeast: one baler at another warehouse, from the same poll log; never in Monroe's totals
  const PR = { wk: curWeek };
  function renderPrnDays(Pn) {                          // one week, day by day
    const first = mondayOf(Pn.first_day), opts = []; for (let w = curWeek; w >= first && opts.length < 60; w = addDays(w, -7)) opts.push([w, weekLabel(w)]);
    pager($("#prnPager"), opts, PR.wk, v => { PR.wk = v; renderPrnDays(Pn); });
    const by = new Map(Pn.days.map(d => [d[0], d]));
    const days = [0, 1, 2, 3, 4, 5, 6].map(i => addDays(PR.wk, i)).filter((d, i) => i < 5 || by.has(d));
    const rows = days.map(d => { const x = by.get(d); return { d, lbs: x ? x[1] : 0, bales: x ? x[2] : 0, avg: !!(x && x[3]) }; });
    const tl = rows.reduce((t, r) => t + r.lbs, 0), tb = rows.reduce((t, r) => t + r.bales, 0), max = Math.max(1, ...rows.map(r => r.lbs));
    const upto = live ? live.day : D.today;
    $("#prnDayTitle").textContent = (PR.wk === curWeek ? "This week so far: " : "The week of " + fmtDay(PR.wk, { month: "short", day: "numeric" }) + ": ") + fmt(tl) + " lbs in " + fmt(tb) + " bale" + (Math.round(tb) === 1 ? "" : "s");
    $("#prnDays").innerHTML = '<div class="table-wrap"><table><thead><tr><th>Day</th><th></th><th class="num">Pounds</th><th class="num">Bales</th><th class="num">Lbs a bale</th></tr></thead><tbody>'
      + rows.map(r => '<tr><td class="mname">' + h(fmtDay(r.d, { weekday: "short", month: "short", day: "numeric" })) + (r.d === upto ? ' <span class="muted">today</span>' : "") + '</td><td style="width:40%">' + (r.lbs > 0 ? '<span class="wkbar" style="width:' + (100 * r.lbs / max).toFixed(1) + '%"></span>' : "") + '</td><td class="num">'
        + (r.lbs ? fmt(r.lbs) + (r.avg ? "*" : "") : '<span class="muted">' + (r.d > upto ? "" : "–") + '</span>') + '</td><td class="num">' + (r.bales >= 0.5 ? fmt(r.bales) : '<span class="muted">' + (r.d > upto ? "" : "–") + '</span>') + '</td><td class="num">' + (r.bales >= 0.5 ? fmt(r.lbs / r.bales) : "") + '</td></tr>').join("")
      + '</tbody><tfoot><tr><td>Week</td><td></td><td class="num total">' + fmt(tl) + '</td><td class="num total">' + fmt(tb) + '</td><td class="num">' + (tb >= 0.5 ? fmt(tl / tb) : "") + '</td></tr></tfoot></table></div>'
      + (rows.some(r => r.avg) ? '<div class="card-foot">* averaged over the days between two sightings of the job.</div>' : "");
  }
  function renderPrn() {
    const Pn = D.prn;
    if (!Pn || !(Pn.days || []).length) { $("#prnStrip").innerHTML = ""; $("#prnDays").innerHTML = ""; $("#prnWeeks").innerHTML = '<div class="empty">No PRN Southeast baler jobs in the cieTrade poll log yet.</div>'; return; }
    const wkOf = new Map(); Pn.days.forEach(([d, lbs, bales, avg]) => { const w = mondayOf(d), a = wkOf.get(w) || { lbs: 0, bales: 0, avg: false }; a.lbs += lbs; a.bales += bales; a.avg = a.avg || !!avg; wkOf.set(w, a); });
    const weeks = []; for (let i = 0; i < 13; i++) weeks.push(addDays(curWeek, -7 * i));
    const get = w => wkOf.get(w) || { lbs: 0, bales: 0, avg: false };
    const per = a => a.bales >= 0.5 ? fmt(a.lbs / a.bales) : "–";
    const cell = (label, value, sub, tone) => '<div><div class="sl">' + label + '</div><div class="sv">' + value + '</div>' + (sub ? '<div class="ss ' + (tone || "") + '">' + sub + '</div>' : "") + '</div>';
    const td = Pn.days.find(d => d[0] === (live ? live.day : D.today)) || [null, 0, 0];
    const tw = get(curWeek), lw = get(addDays(curWeek, -7)), open = (Pn.open_jobs || []), last = (Pn.entries || [])[0];
    const when = t => fmtShort(t.slice(0, 10)) + " " + clock(parseTs(t));
    const oLbs = open.reduce((t, j) => t + j.lbs, 0), oBales = open.reduce((t, j) => t + j.bales, 0);
    $("#prnStrip").innerHTML = cell("Today · " + h(Pn.name), fmt(td[1]) + ' <span class="unit">lbs</span>', fmt(td[2]) + " bale" + (Math.round(td[2]) === 1 ? "" : "s") + (td[2] >= 0.5 ? " · " + fmt(td[1] / td[2]) + " lbs a bale" : ""))
      + cell("This week", fmt(tw.lbs), fmt(tw.bales) + " bales · last week " + fmt(lw.lbs) + " lbs")
      + cell("Open job" + (open.length === 1 ? " " + open[0].job : open.length ? "s" : ""), open.length ? fmt(oLbs) : "–", open.length ? fmt(oBales) + " bales so far · opened " + h(fmtShort(open[0].opened.slice(0, 10))) : "no job open", open.length ? "" : "warn")
      + cell("Last entry", last ? '<span class="small">' + h(when(last.t)) + '</span>' : "–", last ? (last.lbs > 0 ? "+" : "") + fmt(last.lbs) + " lbs" + (last.bales ? " · " + (last.bales > 0 ? "+" : "") + last.bales + " bale" + (Math.abs(last.bales) === 1 ? "" : "s") : "") : "");
    renderPrnDays(Pn);
    const max = Math.max(1, ...weeks.map(w => get(w).lbs));
    $("#prnTitle").textContent = "The last 13 weeks came to " + compact(weeks.reduce((t, w) => t + get(w).lbs, 0)) + " lbs in " + fmt(weeks.reduce((t, w) => t + get(w).bales, 0)) + " bales";
    $("#prnWeeks").innerHTML = '<div class="table-wrap"><table><thead><tr><th>Week of</th><th></th><th class="num">Pounds</th><th class="num">Bales</th><th class="num">Lbs a bale</th></tr></thead><tbody>'
      + weeks.map(w => { const a = get(w); return '<tr><td class="mname">' + h(fmtDay(w, { month: "short", day: "numeric" })) + (w === curWeek ? ' <span class="muted">this week</span>' : "") + '</td><td style="width:40%">' + (a.lbs > 0 ? '<span class="wkbar" style="width:' + (100 * a.lbs / max).toFixed(1) + '%"></span>' : "") + '</td><td class="num">' + (a.lbs ? fmt(a.lbs) + (a.avg ? "*" : "") : '<span class="muted">–</span>') + '</td><td class="num">' + (a.bales >= 0.5 ? fmt(a.bales) : '<span class="muted">–</span>') + '</td><td class="num">' + per(a) + '</td></tr>'; }).join("")
      + '</tbody></table></div>';
    $("#prnNote").textContent = "Pounds and bales count on the day they were entered in cieTrade, so a batch entered late shows as one large week after empty ones."
      + (weeks.some(w => get(w).avg) ? " * includes pounds averaged over the days between two sightings of the job." : "") + " Data since " + fmtDay(Pn.first_day, { month: "short", day: "numeric", year: "numeric" }) + ".";
    const feed = $("#prnFeed"); feed.replaceChildren();
    (Pn.entries || []).forEach(c => { const li = document.createElement("li"); const t = document.createElement("span"); t.className = "t"; t.textContent = fmtDay(c.t.slice(0, 10), { month: "short", day: "numeric" }) + " " + clock(parseTs(c.t));
      const w = document.createElement("span"); w.textContent = "job " + c.job + (c.bales ? " · " + (c.bales > 0 ? "+" : "") + c.bales + " bale" + (Math.abs(c.bales) === 1 ? "" : "s") : "");
      const v = document.createElement("span"); v.className = "v" + (c.lbs < 0 ? " neg" : ""); v.textContent = (c.lbs > 0 ? "+" : "") + fmt(c.lbs) + " lbs"; li.append(t, w, v); feed.appendChild(li); });
    if (!(Pn.entries || []).length) { const li = document.createElement("li"); li.className = "empty"; li.textContent = "No entries seen by the poller yet."; feed.appendChild(li); }
  }

  // ---- Shifts (End of Shift reports)
  const reportWeeks = [...new Set(D.reports.map(r => mondayOf(r.date)))]; if (!reportWeeks.includes(curWeek)) reportWeeks.push(curWeek); reportWeeks.sort();
  const S = { wk: curWeek, open: {} };
  function reportCard(sh, r) {
    if (!r) return '<div class="card eos missing"><div class="card-head"><h2>' + sh + ' shift</h2><div class="card-meta warn">No End of Shift report filed</div></div></div>';
    const mh = r.machines.reduce((t, m) => t + (m.machine_hours || 0), 0), man = r.machines.reduce((t, m) => t + (m.man_hours || 0), 0), dt = r.machines.reduce((t, m) => t + (m.downtime_min || 0), 0);
    return '<div class="card eos"><div class="card-head"><h2>' + sh + ' shift</h2><div class="card-meta">filed by ' + h(r.by || "") + (r.filed_at ? " · " + h(r.filed_at) : "") + " · " + r.machines.length + " machines · " + mh + " machine h · " + man + " man h" + (dt ? ' · <span class="warn">' + dt + ' min down</span>' : "") + '</div></div>'
      + '<div class="table-wrap"><table class="sheet"><thead><tr><th>Machine</th><th class="num">Mach h</th><th class="num">Man h</th><th>Operators</th><th>Material</th><th class="num">Down</th><th>Reason</th><th>Comments</th></tr></thead><tbody>'
      + r.machines.map(m => '<tr><td class="mname">' + h(m.machine) + '</td><td class="num">' + (m.machine_hours || "") + '</td><td class="num">' + (m.man_hours || "") + '</td><td>' + h(m.operators || "") + '</td><td>' + h(m.material || "") + '</td><td class="num">' + (m.downtime_min || "") + '</td><td>' + h(m.reason || "") + '</td><td class="c">' + h(m.comment || "") + '</td></tr>').join("")
      + '</tbody></table></div>' + ((r.notes || []).length ? '<div class="notes"><b>Shift notes</b><ul>' + r.notes.map(x => "<li>" + h(x) + "</li>").join("") + '</ul></div>' : "") + '</div>';
  }
  function sheet(r) {                                   // the report as filed, under its day row
    const mh = r.machines.reduce((t, m) => t + (m.machine_hours || 0), 0), man = r.machines.reduce((t, m) => t + (m.man_hours || 0), 0), dt = r.machines.reduce((t, m) => t + (m.downtime_min || 0), 0);
    return '<div class="day-sheet"><div class="card-meta">' + h(r.shift) + ' shift · filed by ' + h(r.by || "") + (r.filed_at ? " · " + h(r.filed_at) : "") + " · " + r.machines.length + " machines · " + mh + " machine h · " + man + " man h" + (dt ? ' · <span class="warn">' + dt + ' min down</span>' : "") + '</div>'
      + '<div class="table-wrap"><table class="sheet"><thead><tr><th>Machine</th><th class="num">Mach h</th><th class="num">Man h</th><th>Operators</th><th>Material</th><th class="num">Down</th><th>Reason</th><th>Comments</th></tr></thead><tbody>'
      + r.machines.map(m => '<tr><td class="mname">' + h(m.machine) + '</td><td class="num">' + (m.machine_hours || "") + '</td><td class="num">' + (m.man_hours || "") + '</td><td>' + h(m.operators || "") + '</td><td>' + h(m.material || "") + '</td><td class="num">' + (m.downtime_min || "") + '</td><td>' + h(m.reason || "") + '</td><td class="c">' + h(m.comment || "") + '</td></tr>').join("")
      + '</tbody></table></div>' + ((r.notes || []).length ? '<div class="notes"><b>Shift notes</b><ul>' + r.notes.map(x => "<li>" + h(x) + "</li>").join("") + '</ul></div>' : "") + '</div>';
  }
  function renderShifts() {
    const wk = S.wk;
    pager($("#shiftsPager"), reportWeeks.slice().reverse().map(w => [w, weekLabel(w)]), wk, v => { S.wk = v; S.open = {}; renderShifts(); });
    const inWk = D.reports.filter(r => mondayOf(r.date) === wk), byDay = {};
    inWk.forEach(r => { (byDay[r.date] = byDay[r.date] || {})[r.shift] = r; });
    const last = live ? live.day : D.data_through;
    const days = [0, 1, 2, 3, 4, 5, 6].map(i => addDays(wk, i)).filter((d, i) => byDay[d] || (i < 5 && d <= last && !closures.has(d))).reverse();
    const chip = (d, sh, r) => {
      const open = S.open[d] === sh, k = d + "|" + sh;
      if (!r) return '<button type="button" class="chip missing" data-k="' + k + '" disabled><b>' + sh + '</b><span class="warn">not filed</span></button>';
      const mh = r.machines.reduce((t, m) => t + (m.machine_hours || 0), 0), man = r.machines.reduce((t, m) => t + (m.man_hours || 0), 0), dt = r.machines.reduce((t, m) => t + (m.downtime_min || 0), 0);
      return '<button type="button" class="chip' + (open ? " open" : "") + '" data-k="' + k + '" aria-expanded="' + open + '"><b>' + sh + ' · ' + h(r.by || "filed") + '</b><span>' + (+mh.toFixed(2)) + ' machine h · ' + (dt ? '<span class="warn">' + dt + ' min down</span>' : (+man.toFixed(2)) + ' man h') + '</span></button>';
    };
    $("#shiftsBody").innerHTML = !days.length ? '<div class="empty">No production days in this week yet.</div>'
      : days.map(d => { const o = S.open[d], r = o && (byDay[d] || {})[o];
        return '<div class="day' + (r ? " expanded" : "") + '"><div class="day-row"><div class="day-name">' + fmtDay(d) + '<span>' + fmt(dayLbs(d, "all")) + ' lbs</span></div>' + ["1st", "2nd", "3rd"].map(sh => chip(d, sh, (byDay[d] || {})[sh])).join("") + '</div>' + (r ? sheet(r) : "") + '</div>'; }).join("");
    $$(".chip:not([disabled])", $("#shiftsBody")).forEach(b => b.addEventListener("click", () => { const [d, sh] = b.dataset.k.split("|"); S.open[d] = S.open[d] === sh ? null : sh; renderShifts(); }));
  }

  // ---- Machines
  const METRICS = { lbs: ["Pounds", "lbs/wk", v => compact(v)], lbs_h: ["Lbs per hour", "lbs per machine hour", v => fmt(v)], cost_lb: ["Labor $ per lb", "labor $ per lb", v => money(v, 3)] };
  // Pounds scale to the largest week; a ratio scales to its average line, since one week with a few reported hours can be 20x the
  // rest and would flatten the line that matters. Raw weeks above the plot are clipped at the top.
  function scaleOf(f) {
    const avg = f.avg.filter(v => v !== null), raw = f.raw.filter(v => v !== null);
    if (f.k === "lbs" || !avg.length) return Math.max(1e-9, ...avg, ...raw) * 1.08;
    const top = Math.max(...avg); return Math.max(1e-9, top, ...raw.filter(v => v <= top * 1.6)) * 1.15;
  }
  const M = { shift: "all", metric: "lbs" };
  const completeWeeks = allWeeks.filter(w => w < curWeek);
  function metricOf(a, k) { if (!a) return k === "lbs" ? 0 : null; if (k === "lbs") return a.lbs; if (k === "lbs_h") return a.mh > 0 ? a.lbs_h / a.mh : null; return a.lbs_c > 0 ? a.cost / a.lbs_c : null; }
  function rollOf(list, k) {                           // ratio of sums over the window; a plain mean for pounds
    const s = acc(); let n = 0; list.forEach(a => { n++; if (!a) return; for (const f in s) s[f] += a[f]; });
    if (k === "lbs") return n ? s.lbs / n : null; return metricOf(s, k);
  }
  function facetSvg(f, fmtV) {
    const width = 320, height = 128, top = 10, bottom = 20, left = 8, right = 62, pw = width - left - right, ph = height - top - bottom;
    const vmax = scaleOf(f), k = f.avg.length, clip = "clip" + f.m.replace(/\W/g, "");
    const x = i => left + pw * i / Math.max(k - 1, 1), y = v => top + ph - ph * v / vmax;
    const lastI = (() => { for (let i = k - 1; i >= 0; i--) if (f.avg[i] !== null) return i; return -1; })();
    const ye = lastI >= 0 ? y(f.avg[lastI]) : null;
    let s = '<svg class="facet" viewBox="0 0 ' + width + " " + height + '" role="img" aria-label="' + h(name(f.m)) + '"><defs><clipPath id="' + clip + '"><rect x="0" y="0" width="' + (left + pw + 1) + '" height="' + (top + ph + 1) + '"/></clipPath></defs>';
    [vmax * 0.5, vmax * 0.9].forEach(g => { s += '<line x1="' + left + '" x2="' + (left + pw) + '" y1="' + y(g).toFixed(1) + '" y2="' + y(g).toFixed(1) + '" class="grid"/>';
      if (ye === null || Math.abs(y(g) - ye) > 12) s += '<text x="' + (left + pw + 4) + '" y="' + (y(g) + 3).toFixed(1) + '" class="tick">' + fmtV(g) + '</text>'; });
    s += '<line x1="' + left + '" x2="' + (left + pw) + '" y1="' + y(0).toFixed(1) + '" y2="' + y(0).toFixed(1) + '" class="axis"/>';
    const poly = (arr, cls) => { let out = "", run = []; const flush = () => { if (run.length) out += '<polyline points="' + run.join(" ") + '" class="' + cls + '"/>'; run = []; };
      arr.forEach((v, i) => { if (v === null) flush(); else run.push(x(i).toFixed(1) + "," + y(v).toFixed(1)); }); flush(); return out; };
    s += '<g clip-path="url(#' + clip + ')">' + poly(f.raw, "raw") + '</g>' + poly(f.avg, "avg");
    if (lastI >= 0) s += '<circle cx="' + x(lastI).toFixed(1) + '" cy="' + ye.toFixed(1) + '" r="4.5" class="end"/><text x="' + (left + pw + 4) + '" y="' + (ye + 4).toFixed(1) + '" class="endlab">' + fmtV(f.avg[lastI]) + '</text>';
    s += '<text x="' + left + '" y="' + (height - 6) + '" class="tick">' + fmtDay(f.weeks[0], { month: "short", day: "numeric" }) + '</text><text x="' + (left + pw) + '" y="' + (height - 6) + '" class="tick" text-anchor="end">' + fmtDay(f.weeks[k - 1], { month: "short", day: "numeric" }) + '</text>';
    s += '<line class="xh" style="display:none"/><circle class="hover-dot" r="4" style="display:none"/></svg>';
    return s;
  }
  function renderMachines() {
    const sh = M.shift, k = M.metric, [mlabel, unit, fmtV] = METRICS[k];
    const win = D.avg_window, shown = completeWeeks.slice(-D.facet_weeks), span = completeWeeks.slice(-(D.facet_weeks + win - 1));
    const wkSet = new Set(span), per = aggBy(r => wkSet.has(DI[r[0]].wk) && shiftOk(r, sh), r => DI[r[0]].wk + "|" + D.machines[r[2]]);
    const facets = [];
    D.machines.forEach(m => {
      const raw = shown.map(w => metricOf(per.get(w + "|" + m), k));
      if (!raw.some(v => v !== null && v !== 0)) return;
      const avg = shown.map(w => { const i = span.indexOf(w); return rollOf(span.slice(Math.max(0, i - win + 1), i + 1).map(x => per.get(x + "|" + m)), k); });
      const lastI = avg.map((v, i) => v === null ? -1 : i).filter(i => i >= 0).pop();
      const last = lastI === undefined ? null : avg[lastI], prev = lastI !== undefined && lastI - win >= 0 ? avg[lastI - win] : null;
      facets.push({ m, k, weeks: shown, raw, avg, last, prev });
    });
    $("#machNote").textContent = mlabel + " per machine by week, last " + D.facet_weeks + " complete weeks" + (sh === "all" ? "" : ", " + sh + " shift") + ". The line is the " + win + "-week average; the faint trace is each week as booked. Hover or tap a chart for values." + (k === "lbs" ? "" : " Hour and cost figures use only rows where hours were reported (the End of Shift form), so weeks without them show a gap. Labor cost is man hours at the operator rate; no overhead is added.");
    $("#facets").innerHTML = !facets.length ? '<div class="empty">No ' + mlabel.toLowerCase() + ' data for this selection.</div>' : facets.map(f => {
      const [sub, tone] = f.prev !== null && f.last !== null ? deltaHtml(f.last, f.prev, win + " weeks ago") : ["", ""];
      const subTxt = sub && k !== "lbs" ? sub.replace(/\(.*\)$/, "(" + fmtV(f.prev) + ")") : sub;
      return '<div class="facet-card"><div class="facet-head">' + swatch(f.m) + '<b>' + h(name(f.m)) + '</b><span class="facet-val">' + (f.last === null ? "–" : fmtV(f.last)) + '<small> ' + h(unit) + '</small></span></div>' + facetSvg(f, fmtV) + '<div class="facet-sub ' + tone + '">' + h(subTxt) + '</div></div>'; }).join("");
    $$("svg.facet", $("#facets")).forEach((svg, i) => {
      const f = facets[i], vb = svg.viewBox.baseVal, kk = f.avg.length, left = 8, pw = vb.width - 8 - 62, x = j => left + pw * j / Math.max(kk - 1, 1);
      const xh = $(".xh", svg), dot = $(".hover-dot", svg);
      const vmax = scaleOf(f), y = v => 10 + (vb.height - 30) - (vb.height - 30) * v / vmax;
      function at(ev) { const r = svg.getBoundingClientRect(), px = (ev.clientX - r.left) * vb.width / r.width; let j = Math.round((px - left) / pw * Math.max(kk - 1, 1)); j = Math.max(0, Math.min(kk - 1, j));
        xh.setAttribute("x1", x(j)); xh.setAttribute("x2", x(j)); xh.setAttribute("y1", 4); xh.setAttribute("y2", vb.height - 18); xh.style.display = "";
        if (f.avg[j] !== null) { dot.setAttribute("cx", x(j)); dot.setAttribute("cy", y(f.avg[j])); dot.style.display = ""; } else dot.style.display = "none";
        showTip(ev, name(f.m) + " · week of " + fmtDay(f.weeks[j], { month: "short", day: "numeric" }), [[win + "-wk average", f.avg[j] === null ? "–" : fmtV(f.avg[j]) + " " + unit], ["That week", f.raw[j] === null ? "no hours reported" : fmtV(f.raw[j]) + " " + unit]]); }
      const off = ev => { if (ev && ev.pointerType === "touch") return; xh.style.display = "none"; dot.style.display = "none"; hideTip(); };
      svg.addEventListener("pointermove", at); svg.addEventListener("pointerdown", at); svg.addEventListener("pointerleave", off);
    });
  }

  // ---- chrome: theme, sidebar, routing
  const root = document.documentElement;
  try { const t = localStorage.getItem("beta-theme"); if (t) root.setAttribute("data-theme", t); } catch (e) {}
  $$("[data-theme-toggle]").forEach(b => b.addEventListener("click", () => {
    const dark = root.getAttribute("data-theme") === "dark" || (!root.getAttribute("data-theme") && matchMedia("(prefers-color-scheme: dark)").matches);
    root.setAttribute("data-theme", dark ? "light" : "dark"); try { localStorage.setItem("beta-theme", dark ? "light" : "dark"); } catch (e) {} }));
  const app = $(".app");
  try { if (localStorage.getItem("beta-nav") === "collapsed") app.classList.add("collapsed"); } catch (e) {}
  $("#collapse").addEventListener("click", () => { app.classList.toggle("collapsed"); try { localStorage.setItem("beta-nav", app.classList.contains("collapsed") ? "collapsed" : "open"); } catch (e) {} });
  const titles = { today: "Today", live: "Live", week: "Week at a glance", shifts: "End of Shift reports", machines: "Machines", prn: "PRN Southeast baler", more: "More" };
  function show(n) { if (!titles[n]) n = "today"; $$(".view").forEach(v => { v.hidden = v.dataset.view !== n; }); $$("[data-nav]").forEach(a => a.classList.toggle("active", a.dataset.nav === n)); $("#pageTitle").textContent = titles[n]; hideTip(); window.scrollTo({ top: 0 }); if (n === "week" && typeof renderWeek === "function" && $("#weekPager").children.length) renderWeek(); if (n === "live" && typeof renderLive === "function") renderLive(); }
  window.addEventListener("hashchange", () => show(location.hash.slice(1)));
  show(location.hash.slice(1));
  seg($("#todaySeg"), shiftOptions, T.shift, k => { T.shift = k; renderToday(); });
  seg($("#weekSeg"), shiftOptions, W.shift, k => { W.shift = k; renderWeek(); });
  seg($("#machSeg"), shiftOptions, M.shift, k => { M.shift = k; renderMachines(); });
  seg($("#metricSeg"), Object.entries(METRICS).map(([k, v]) => [k, v[0]]), M.metric, k => { M.metric = k; $("#metricSel").value = k; renderMachines(); });
  { const sel = $("#metricSel"); Object.entries(METRICS).forEach(([k, v]) => { const o = document.createElement("option"); o.value = k; o.textContent = v[0]; sel.appendChild(o); }); sel.value = M.metric;
    sel.addEventListener("change", () => { M.metric = sel.value; $$("#metricSeg .seg-btn").forEach(x => x.classList.toggle("active", x.dataset.k === sel.value)); renderMachines(); }); }
  renderToday(); renderWeek(); renderShifts(); renderMachines(); renderPrn();
  let rt; window.addEventListener("resize", () => { clearTimeout(rt); rt = setTimeout(() => { renderWeek(); renderToday(); renderLive(); }, 150); });

  // ---- live feed
  function refresh() {
    if (!D.feed) return;
    fetch(D.feed + "?t=" + Date.now(), { cache: "no-store" }).then(r => r.ok ? r.json() : Promise.reject(r.status)).then(L => {
      const first = !live; live = L; feedFailed = false;
      if (first && !T.userSet) T.day = L.day;
      renderToday(); renderLive(); if (first) { renderWeek(); renderShifts(); }
    }).catch(() => { feedFailed = true; renderToday(); renderLive(); });
  }
  refresh(); setInterval(refresh, 60000);
})();
"""


def render(D: dict) -> str:
    nav_side = "".join(f'<a href="#{k}" data-nav="{k}">{ICONS[k]}<span>{lab}</span></a>' for k, lab in NAV)
    nav_tab = "".join(f'<a href="#{k}" data-nav="{k}">{ICONS[k]}{lab}</a>' for k, lab in NAV if k not in ("more", "prn"))
    banner = (f'<div class="banner">cieTrade API unavailable since {e(str(D["api_down_since"])[:16].replace("T", " "))}; figures are through the last good poll.</div>'
              if D.get("api_down_since") else "")
    data = json.dumps(D, separators=(",", ":")).replace("</", "<\\/")
    through = datetime.strptime(D["data_through"], "%Y-%m-%d").strftime("%a %b %-d")
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>Walton production</title>
<meta name="description" content="Walton Logistics production dashboard">
<style>{CSS}</style>
</head>
<body>
<div class="app">
  <aside class="side">
    <div class="brand"><div class="mark" aria-hidden="true"></div><div><b>Walton production</b><small>Plus Monroe</small></div></div>
    <nav class="nav" aria-label="Views">{nav_side}</nav>
    <div class="spacer"></div>
    <button class="icon-btn" data-theme-toggle type="button">◐ <span>Light / dark</span></button>
    <button class="icon-btn" id="collapse" type="button" aria-label="Collapse sidebar">⇔ <span>Collapse</span></button>
    <div class="side-foot">Data through {e(D["data_through"])}</div>
  </aside>
  <main class="main">
    <div class="topbar"><h1 id="pageTitle">Today</h1><div class="date">{e(through)} · <a href="classic/" class="only-desk">classic site</a><a href="#more" class="only-phone" data-nav="more">More</a></div></div>
    {banner}
    <section class="view" data-view="today">
      <div class="controls"><div class="pager" id="todayPager"></div><div class="seg" id="todaySeg" role="group" aria-label="Shift"></div></div>
      <div class="strip" id="todayStrip"></div>
      <div class="card">
        <div class="card-head"><h2 id="todayTitle">Pounds by machine</h2><div class="card-meta" id="todayMeta"></div></div>
        <div class="bars" id="todayBars"></div>
        <div class="key" id="todayKey"></div>
        <ul class="flags" id="todayFlags"></ul>
      </div>
    </section>
    <section class="view" data-view="live" hidden>
      <div class="hero"><div class="hero-label" id="liveHeroLabel">Pounds today so far</div><div class="hero-value" id="liveHeroValue">–</div><div class="hero-sub" id="liveHeroSub">connecting to the live feed…</div></div>
      <div class="tiles" id="liveTiles"></div>
      <div class="card" id="liveCard">
        <div class="card-head"><h2 id="liveTitle">Through the day</h2><div class="card-meta" id="liveMeta"></div></div>
        <div id="liveChart"></div>
        <div class="legend" id="liveLegend"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 id="liveFeedTitle">Latest changes</h2><div class="card-meta">newest first · each line is one cieTrade entry seen by the poller</div></div>
        <ol class="feed" id="liveFeed"></ol>
      </div>
    </section>
    <section class="view" data-view="week" hidden>
      <div class="controls"><div class="pager" id="weekPager"></div><div class="seg" id="weekSeg" role="group" aria-label="Shift"></div></div>
      <div class="card wk">
        <div class="card-head"><h2 id="weekTitle"></h2><div class="card-meta" id="weekMeta"></div></div>
        <div class="legend" id="weekLegend"></div>
        <div id="weekChart"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2>By machine and day</h2><div class="card-meta">Guillotine's rolls count when it books no output. – means no job that day.</div></div>
        <div id="weekTable"></div>
      </div>
    </section>
    <section class="view" data-view="shifts" hidden>
      <div class="controls"><div class="pager" id="shiftsPager"></div><div class="controls-note">One row per day, newest first. Tap a shift to open the report as filed · <a href="shift/">open the form</a></div></div>
      <div id="shiftsBody"></div>
    </section>
    <section class="view" data-view="machines" hidden>
      <div class="controls"><div class="seg" id="machSeg" role="group" aria-label="Shift"></div><div class="seg only-desk" id="metricSeg" role="group" aria-label="Metric"></div><select class="sel only-phone" id="metricSel" aria-label="Metric"></select><div class="controls-note" id="machNote"></div></div>
      <div class="facets" id="facets"></div>
    </section>
    <section class="view" data-view="prn" hidden>
      <div class="strip" id="prnStrip"></div>
      <div class="controls"><div class="pager" id="prnPager"></div></div>
      <div class="card">
        <div class="card-head"><h2 id="prnDayTitle">By day</h2><div class="card-meta">each day's pounds and bales as entered in cieTrade</div></div>
        <div id="prnDays"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 id="prnTitle">By week</h2><div class="card-meta">pounds and bales as entered in cieTrade · not part of Monroe's totals</div></div>
        <div id="prnWeeks"></div>
        <div class="card-foot" id="prnNote"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2>Latest entries</h2><div class="card-meta">newest first · each line is one change seen by the poller</div></div>
        <ol class="feed" id="prnFeed"></ol>
      </div>
    </section>
    <section class="view" data-view="more" hidden>
      <div class="card"><div class="card-head"><h2>More</h2></div>
      <ul class="links">
        <li><a href="#prn" data-nav="prn">PRN Southeast baler</a><span>pounds and bales from the PRN Southeast warehouse, kept apart from Monroe's totals</span></li>
        <li><a href="classic/">Classic dashboard</a><span>the previous site: every chart and table, weekly trends, costs</span></li>
        <li><a href="classic/daily.html">Classic daily details</a><span>day-by-day calendar with notes and validation</span></li>
        <li><a href="shift/">End of Shift form</a><span>for supervisors, works on a phone</span></li>
        <li><a href="wall/">Wall screen</a><span>today so far in large type, for a TV on the floor; refreshes itself</span></li>
      </ul>
      <div class="card-foot">Data through {e(D["data_through"])} · dashboard rebuilt {e(str(D["last_poll"] or "")[:16].replace("T", " "))} · cieTrade polled every 10 minutes · the page carries the last {EMBED_WEEKS} weeks.</div>
      </div>
    </section>
  </main>
</div>
<nav class="tabbar" aria-label="Views">{nav_tab}</nav>
<div class="tip" id="tip" role="status" aria-live="polite"></div>
<script id="data" type="application/json">{data}</script>
<script>{JS}</script>
</body>
</html>"""


WALL_CSS = r"""
:root { color-scheme: dark; --page:#111210; --card:#1a1b18; --ink:#f3f4f1; --ink-2:#c3c2b7; --muted:#9a9890; --line:rgba(255,255,255,.10); --track:#24251f; --brand:#2d9a72; --good:#4fc36a; --warn:#f2b45a; --bad:#e06c6c; }
* { box-sizing:border-box; } html, body { margin:0; height:100%; background:var(--page); color:var(--ink); font:clamp(16px, 1.6vw, 26px)/1.35 system-ui,-apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif; }
.wall { min-height:100vh; padding:3.2vh 4vw; display:flex; flex-direction:column; gap:3vh; }
.top, .foot { display:flex; justify-content:space-between; gap:2vw; color:var(--muted); font-size:clamp(15px, 1.5vw, 24px); } .foot { border-top:1px solid var(--line); padding-top:2vh; }
.dot { display:inline-block; width:.7em; height:.7em; border-radius:50%; background:var(--good); margin-right:.5em; vertical-align:-.05em; } .dot.stale { background:var(--warn); } .dot.down, .dot.off { background:var(--bad); }
.grid { display:grid; grid-template-columns:1fr 1fr; gap:4vw; flex:1; align-items:start; }
.label { font-size:clamp(16px, 1.7vw, 28px); color:var(--ink-2); } .hero { font-size:clamp(72px, 9.5vw, 170px); font-weight:700; letter-spacing:-.03em; line-height:1; margin:.05em 0 .25em; }
.pace-head { display:flex; justify-content:space-between; gap:1em; font-size:clamp(15px, 1.5vw, 24px); color:var(--ink-2); margin:5vh 0 .8em; } .pace-head b { color:var(--ink); font-weight:650; }
.pace { position:relative; height:clamp(18px, 2.2vw, 34px); background:var(--track); border-radius:.3em; } .pace .fill { position:absolute; left:0; top:0; bottom:0; background:var(--brand); border-radius:.3em 0 0 .3em; }
.pace { margin-bottom:2.4em; } .pace .mark { position:absolute; top:-.4em; bottom:-.4em; width:3px; background:var(--ink); } .pace .mark-lab { position:absolute; top:calc(100% + .6em); font-size:clamp(13px, 1.2vw, 20px); color:var(--ink-2); white-space:nowrap; transform:translateX(clamp(-100%, -50%, 0%)); }
.bars { display:grid; grid-template-columns:auto minmax(0,1fr) auto; gap:2.2vh 1.6vw; align-items:center; font-size:clamp(18px, 2vw, 32px); }
.bars .nm { font-weight:600; display:flex; align-items:center; gap:.5em; white-space:nowrap; } .bars .sw { width:.55em; height:.55em; border-radius:.15em; flex:none; }
.bars .tr { position:relative; height:clamp(22px, 2.6vw, 40px); background:var(--track); border-radius:0 .25em .25em 0; } .bars .fl { position:absolute; left:0; top:0; bottom:0; border-radius:0 .25em .25em 0; }
.bars .tk { position:absolute; top:-.3em; bottom:-.3em; width:3px; background:var(--ink-2); }
.bars .v { text-align:right; font-weight:700; font-variant-numeric:tabular-nums; } .bars .idle { color:var(--muted); font-weight:500; font-size:.8em; }
.msg { font-size:clamp(18px, 2vw, 32px); color:var(--muted); }
@media (max-width: 900px) { .grid { grid-template-columns:1fr; } .hero { font-size:clamp(56px, 18vw, 110px); } .wall { padding:4vh 5vw; } }
"""

WALL_JS = r"""
(function () {
  const D = JSON.parse(document.getElementById("data").textContent);
  const $ = s => document.querySelector(s);
  const h = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
  const fmt = v => Math.round(v).toLocaleString("en-US");
  const compact = v => Math.abs(v) >= 1e4 ? (v / 1e3).toFixed(1) + "K" : fmt(v);
  const parseTs = s => { const [d, t] = s.split("T"); const [Y, M, Dd] = d.split("-").map(Number); const [hh, mm, ss] = (t || "0:0:0").split(":").map(Number); return new Date(Y, M - 1, Dd, hh, mm, ss || 0); };
  const clock = d => d.toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" });
  const wd = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"];
  const name = m => D.names[m] || m, col = m => D.colors[m] || "#4a3aa7";
  let live = null, failedAt = null;
  function render() {
    const L = live;
    if (!L) { $("#msg").textContent = failedAt ? "Live feed unavailable since " + clock(failedAt) + "; the poller publishes it every 10 minutes." : "Connecting to the live feed…"; return; }
    const gen = parseTs(L.generated), age = Math.max(0, Math.round((Date.now() - gen) / 60000)), state = !L.poll_ok ? "down" : age > 30 ? "stale" : "ok";
    const day = parseTs(L.day + "T12:00:00"), dow = (day.getDay() + 6) % 7, norm = D.normals[String(dow)] || null;
    $("#date").textContent = day.toLocaleDateString("en-US", { weekday: "long", month: "short", day: "numeric" }) + (L.current_shift ? " · " + L.current_shift + " shift on now" : " · no shift scheduled");
    $("#feed").innerHTML = '<span class="dot ' + state + '"></span>' + (state === "down" ? "cieTrade unavailable since " + h(clock(parseTs(L.api_down_since || L.last_poll))) : "cieTrade " + (age < 1 ? "just now" : age + " min ago"));
    $("#hero").textContent = fmt(L.lbs_today);
    const mins = Math.max(0, Math.min(1440, (gen - parseTs(L.day_start)) / 60000));
    const sh = D.shift_hours, start = sh["1st"][0], stot = norm ? Object.values(norm.shifts || {}).reduce((a, b) => a + b, 0) : 0;
    let frac = mins / 1440;
    if (stot) { let done = 0; Object.entries(sh).forEach(([k, [a, b]]) => { const s0 = (a - start) * 60, s1 = (b - start) * 60; done += (norm.shifts[k] || 0) * Math.max(0, Math.min(1, (mins - s0) / (s1 - s0))); }); frac = done / stot; }
    if (norm && norm.total) {
      const projected = frac >= 0.1 ? L.lbs_today / frac : null;
      $("#paceHead").innerHTML = '<span>Pace against a normal ' + wd[dow] + '</span><b>' + (projected ? "on course for " + compact(projected) + " of " + compact(norm.total) : "a normal day is " + compact(norm.total)) + '</b>';
      const fill = Math.min(100, 100 * L.lbs_today / norm.total), mark = Math.min(100, 100 * frac);
      $("#pace").innerHTML = '<div class="fill" style="width:' + fill.toFixed(1) + '%"></div><div class="mark" style="left:' + mark.toFixed(1) + '%"></div><div class="mark-lab" style="left:' + mark.toFixed(1) + '%">where a normal day is at ' + h(clock(gen)) + '</div>';
      $("#paceWrap").hidden = false;
    } else $("#paceWrap").hidden = true;
    const per = new Map((L.machines || []).map(m => [m.m, m.lbs]));
    const usual = norm ? Object.keys(norm.per) : [];
    usual.forEach(m => { if (!per.has(m)) per.set(m, 0); });
    const rank = m => { const i = (D.machines || []).indexOf(m); return i < 0 ? 1e9 : i; };
    const rows = [...per.entries()].sort((a, b) => rank(a[0]) - rank(b[0]));
    const max = Math.max(1, ...rows.map(r => r[1]), ...rows.map(r => (norm && norm.per[r[0]]) || 0));
    $("#bars").innerHTML = rows.map(([m, v]) => { const nv = (norm && norm.per[m]) || 0;
      return '<div class="nm' + (v ? "" : " idle") + '"><span class="sw" style="background:' + h(col(m)) + (v ? "" : ";opacity:.5") + '"></span>' + h(name(m)) + '</div>'
        + '<div class="tr">' + (v ? '<div class="fl" style="width:' + (100 * v / max).toFixed(1) + '%;background:' + h(col(m)) + '"></div>' : "") + (nv ? '<div class="tk" style="left:' + (100 * nv / max).toFixed(1) + '%"></div>' : "") + '</div>'
        + '<div class="v' + (v ? "" : " idle") + '">' + (v ? fmt(v) : "no job yet") + '</div>'; }).join("") || '<div class="msg">Nothing entered yet this production day.</div>';
    const filed = (D.reports || []).filter(r => r.date === L.day), by = s => (filed.find(r => r.shift === s) || {}).by;
    const inn = ["1st", "2nd", "3rd"].filter(by), open = ["1st", "2nd", "3rd"].filter(s => !by(s));
    const list = a => a.length > 1 ? a.slice(0, -1).join(", ") + " and " + a[a.length - 1] : a.join("");
    $("#reports").textContent = "Shift reports: " + (inn.length ? inn.map(s => s + " filed by " + by(s)).join(" · ") : "none filed yet") + (open.length ? " · " + list(open) + " open" : "");
    const c = (L.changes || [])[0];
    $("#last").textContent = c ? "Last entry " + clock(parseTs(c.t1)) + " · " + name(c.m) + " " + (c.lbs > 0 ? "+" : "") + fmt(c.lbs) + " lbs" : "";
    $("#msg").textContent = "";
  }
  function refresh() {
    if (!D.feed) { $("#msg").textContent = "No live feed configured."; return; }
    fetch(D.feed + "?t=" + Date.now(), { cache: "no-store" }).then(r => r.ok ? r.json() : Promise.reject(r.status)).then(L => { live = L; failedAt = null; render(); })
      .catch(() => { if (!failedAt) failedAt = new Date(); if (live) { $("#feed").innerHTML = '<span class="dot off"></span>live feed unavailable since ' + h(clock(failedAt)); } else render(); });
  }
  refresh(); setInterval(refresh, 60000);
})();
"""


def render_wall(D: dict) -> str:
    """The wall screen: today so far in large type for a TV on the floor; nothing to tap."""
    small = {k: D[k] for k in ("feed", "machines", "names", "colors", "normals", "shift_hours")}
    small["reports"] = [{"date": r["date"], "shift": r["shift"], "by": r.get("by", "")} for r in D["reports"][-12:]]
    data = json.dumps(small, separators=(",", ":")).replace("</", "<\\/")
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex">
<title>Walton production · wall</title>
<style>{WALL_CSS}</style>
</head>
<body>
<div class="wall">
  <div class="top"><span id="date">Walton production</span><span id="feed"><span class="dot off"></span>connecting…</span></div>
  <div class="grid">
    <div>
      <div class="label">Pounds so far today</div>
      <div class="hero" id="hero">–</div>
      <div id="paceWrap" hidden><div class="pace-head" id="paceHead"></div><div class="pace" id="pace"></div></div>
      <div class="msg" id="msg">Connecting to the live feed…</div>
    </div>
    <div class="bars" id="bars"></div>
  </div>
  <div class="foot"><span id="reports"></span><span id="last"></span></div>
</div>
<script id="data" type="application/json">{data}</script>
<script>{WALL_JS}</script>
</body>
</html>"""


def main(input_path: Path = DEFAULT_INPUT, output_path: Path = DEFAULT_OUTPUT, status_path: Path = STATUS_PATH) -> Path:
    df, status = load(input_path, status_path)
    D = dataset(df, status)
    page = render(D)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(page)
    wall_path = output_path.parent / "wall" / "index.html"
    wall_path.parent.mkdir(parents=True, exist_ok=True)
    wall_path.write_text(render_wall(D))
    print(f"Wrote dashboard to {output_path} ({len(page) // 1024} KB) and the wall screen to {wall_path}")
    return output_path


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    ap.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = ap.parse_args()
    main(args.input, args.output)
