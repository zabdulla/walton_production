# Walton Production Analysis

Aggregates shift-level Excel reports from the Walton recycling facility into
daily production data, validates it, and publishes five interactive
dashboards. Fully automated: data arrives by email, the pipeline fetches,
aggregates, gates on data quality, builds, and publishes — with a cloud
fallback if the primary machine is off.

**Live dashboards:** https://zabdulla.github.io/walton_production/ (today by machine,
live feed, the week, End of Shift reports, machine trends; built for a phone), a wall
screen for a TV at [/wall/](https://zabdulla.github.io/walton_production/wall/), and the
classic site at [/classic/](https://zabdulla.github.io/walton_production/classic/)
(weekly trends) with [/classic/daily.html](https://zabdulla.github.io/walton_production/classic/daily.html)
(daily calendar).

## How data flows

```
cieTrade (converting jobs, polled every 10 min)      End of Shift reports (phone form)
  │  src/cietrade_poll.py → data/cietrade/            │  src/labor_sheet.py → data/labor_entries.xlsx
  ▼                                                   ▼
  src/cietrade_daily.py  pounds per shift-day-machine, hours and crew joined in
  ▼
data/aggregated_daily_data.xlsx    (tracked; canonical snake_case schema; the
                                    2024-mid-2026 history came from the weekly
                                    workbooks in processing_reports/, no longer sent)
  │  src/validate_data.py        11 checks; gating_decision() can BLOCK
  ▼                                publication (restores from snapshot)
5 dashboard builders               templates in *_template.py + dashboard_common.py
  ▼
docs/*.html (published)  +  reports/*.html (local-only, gitignored)
  │  git push → .github/workflows/deploy-pages.yml
  ▼
GitHub Pages
```

Payroll: the pay-period PDFs are no longer produced, so nothing is fetched or
parsed by the pipeline; `src/parse_payroll_pdf.py` and the payroll dashboard
remain as standalone tools over the history in `data/aggregated_payroll.xlsx`
(gitignored — PII) until payroll is rebuilt from QuickBooks.

## The three-layer Monday automation

| Layer | When | What |
|---|---|---|
| launchd (this Mac) | Mon 12:00 local | `src/weekly_update.py` end-to-end; macOS notification (optional now: nothing is fetched, the cloud does the same) |
| Cloud fallback | Mon 18:00 UTC | `.github/workflows/weekly-cloud.yml` — runs the same pipeline headless in Actions if the local run didn't publish |
| Heartbeat | Tue 14:00 UTC | `.github/workflows/heartbeat.yml` opens an issue if Monday's data never landed |
| cieTrade poll | every 10 min | `.github/workflows/cietrade-poll.yml` polls cieTrade in Actions, commits the poll log, rebuilds every dashboard from it and deploys the site — the poll log is the official data set and no Mac needs to be awake (`setup/CIETRADE_API.md`) |

CI (`.github/workflows/build-dashboard.yml`) is **verify-only**: tests + build +
smoke on every push. It never commits back (that pattern caused chronic rebase
conflicts; the weekly job is the single publisher).

## Operations runbook

```bash
python3 src/last_run_status.py            # did the last run work? what's next?
python3 src/weekly_update.py              # manual full run (fetch→publish)
python3 src/weekly_update.py --no-push               # rebuild only
python3 src/aggregate_daily_data.py --full          # full re-parse of all workbooks
gh workflow run deploy-pages.yml          # re-deploy Pages manually
gh workflow run weekly-cloud.yml -f force=true      # force a cloud run
python3 -m pytest tests/ -q               # 222 tests
```

**When the validation gate blocks publication** (run exits 3, notification says
BLOCKED), it's almost always one of:

| Reason | Fix |
|---|---|
| Unmapped product (≥5 rows) | Add to `PRODUCT_CATEGORY_MAP` (or `PRODUCT_TYPO_MAP`) in `src/config.py` |
| Unrostered payroll employee | Add them to `data/employee_roster.json` (see example file for schema/roles) |
| Duplicate rows | Dedup key drift — compare `DEDUP_SUBSET` usage in aggregate vs validate |
| Wrong-weekday rows (last 30 days) | A "Tue" sheet landed on a Monday. The date logic in `aggregate_daily_data.py` regressed — weekly totals hide it, so it blocks rather than warns |

Then re-run `python3 src/weekly_update.py`. The gate restored the previous
data automatically; nothing is corrupted.

**Reading the weekly warnings.** They are tuned to be worth reading — each
line should tell you something specific and currently true. If a warning
becomes permanent background noise, that is a bug in the check, not a fact
of life: retune it, split "new since last run" from settled history, or
acknowledge it (`config.KNOWN_DATA_GAPS`). Chronic warnings train people to
ignore the whole block, which is how real problems go unnoticed for months.

**Bale counts and PRN Southeast.** The balers show bales beside pounds (cieTrade's unit count,
or an estimate marked `≈` where it was not entered), and the PRN Southeast warehouse's baler has
its own view, apart from Monroe's totals. See `setup/CIETRADE_API.md` (*Bale counts and PRN Southeast*).

**Adding a machine** requires touching four dicts in `src/config.py`:
`MACHINE_DATA_RANGES`, `MACHINE_WEEKLY_CAPACITY`,
`MACHINE_WEEKLY_OUTPUT_TARGETS` (optional), `MACHINE_PRESETS`.

## Repository map

```
src/
  config.py                     Single source of truth: machines, products,
                                targets, rates, dedup key, chart palette
  aggregate_daily_data.py       Parse + incremental merge + dedup + atomic write
  validate_data.py              Health checks + publish gating
  parse_payroll_pdf.py          Pay-period PDF parser + roster + comparison (standalone; PDFs no longer produced)
  weekly_update.py              Orchestrator (in-process, 5 steps, notifications)
  graph_client.py / graph_mail.py / eos_workbook.py   Microsoft 365: Graph token, Outlook send, the End of Shift log
  last_run_status.py            Run history / next-scheduled CLI
  atomic.py                     Atomic writes, snapshots, growth sanity check
  dashboard_common.py           Shared CSS/JS: theme tokens, dark mode, mobile
  build_beta_dashboard.py       docs/index.html (the production dashboard; see design/DESIGN.md)
  build_interactive_dashboard.py / interactive_template.py    docs/classic/index.html
  build_daily_dashboard.py     / daily_template.py            docs/classic/daily.html
  build_operator_dashboard.py   reports/operator.html (local)
  build_profit_dashboard.py     reports/profit.html (local)
  build_payroll_dashboard.py    reports/payroll.html (local, anonymized by default)
tests/                          pytest suite (unit + golden-file + HTML smoke)
setup/                          One-time guides: CIETRADE_API, LABOR_CAPTURE, MICROSOFT_365_SETUP, WEEKLY_AUTOMATION
scripts/                        launchd install/uninstall for the Monday job
data/snapshots/                 Rolling backups (last 7 per file, gitignored)
```

Column meanings for the aggregated data: [setup/DATA_DICTIONARY.md](setup/DATA_DICTIONARY.md).

## One-time setup on a new machine

1. `pip install -r requirements.lock`
2. Mail and the End of Shift log: Google ([setup/GMAIL_API_SETUP.md](setup/GMAIL_API_SETUP.md)) or
   Microsoft 365 ([setup/MICROSOFT_365_SETUP.md](setup/MICROSOFT_365_SETUP.md)); the switches
   `MAIL_PROVIDER` and `EOS_SOURCE` pick, default Google
3. Payroll (optional): copy `data/employee_roster.example.json` →
   `data/employee_roster.json` and fill in real names/roles
4. Schedule: `scripts/install_schedule.sh` (Monday noon launchd job)

Details in [setup/WEEKLY_AUTOMATION.md](setup/WEEKLY_AUTOMATION.md).

## Data sensitivity

Production volumes/costs are in the tracked data and published dashboards.
The employee roster and payroll aggregates are **never** committed
(gitignored); the payroll dashboard embeds pseudonyms unless built with
`--with-names`. See CODEBASE_REVIEW.md §0 for the outstanding
repo-visibility decision.
