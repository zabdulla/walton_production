# cieTrade API — converting jobs into the dashboard

Since 2026-08-24 production tonnage comes from cieTrade instead of the hand-built weekly
workbooks. The chain is:

    cieTrade API ─10 min─▶ data/cietrade/ ─▶ cietrade_model ─▶ cietrade_daily ─▶ aggregated_daily_data.xlsx ─▶ dashboards
    End of Shift app ────▶ data/labor_entries.xlsx ──────────────────┘ (hours, crew, material, comments)

## The endpoint

`GET https://api.cietrade.net/ListConvertingJobs` — the Converting Job Inquiry screen as JSON.
Two things authenticate every call: the header `Authorization: Bearer <API key>` (identifies the
database) and the query parameter `UserID=<cieTrade login email>` (identifies who is calling; the
call is logged under that user). Send `Accept: application/json`. Filters: `JobNo`, `DateType`
(JOB | POST), `DateFrom`, `DateTo`, `Warehouse`, `WarehouseStatus`, `Status` (WORK | POSTED | ALL),
`Machine`, `Dept`, `Operator`, `FinishedProduct`. Errors arrive as HTTP 200 with
`[{"ERROR": "..."}]`. Reference: cieTrade's *ListConvertingJobs endpoint reference* v1.0
(2026-09-16) and <https://cietrade.helpscoutdocs.com/article/1689-list-converting-jobs>.

Credentials live outside the repo in `~/.config/walton/cietrade.json` (mode 600):

```json
{"user_id": "<login email>", "api_key": "<token from Settings > Integration > Api Token>"}
```

`CIETRADE_USER_ID` / `CIETRADE_API_KEY` in the environment override the file (CI). The key is
never placed in a URL or a log line.

## The poller — `src/cietrade_poll.py`

**The poll log is the official data set; everything on the dashboard is derived from it after
every poll.** The poller runs every 10 minutes, around the clock, in GitHub Actions
(`.github/workflows/cietrade-poll.yml`). It used to run on one Mac via launchd
(`com.walton.cietrade_poll`), which meant it stopped whenever that laptop slept, and the
dashboards were rebuilt only once a day at 07:30 by another launchd job. Each cloud run now:

1. fetches every unposted job (`Status=WORK`) — the open-jobs snapshot;
2. once an hour, and whenever a job has left the open list since the last good poll (it
   was posted, or deleted), fetches jobs posted in the last 14 days (`DateType=POST`);
   otherwise the postings call is skipped (`CIETRADE_POSTED_EVERY_MINUTES`);
3. appends one line to `data/cietrade/polls.jsonl` (also on failure);
4. when the open-jobs list differs from the previous poll, appends it to
   `data/cietrade/snapshots/<date>.csv` stamped with the poll time;
5. upserts postings into `data/cietrade/posted.csv` (First Seen / Last Seen, edits flagged);
6. republishes the live feed to the gist (see *Live feed* below);
7. commits `data/cietrade/` to `main` — the runner is discarded after every run, and the
   snapshots are the one thing that cannot be re-fetched;
8. rebuilds the dashboards from the fresh log (`src/weekly_update.py --daily --no-commit`:
   cieTrade rows → validate → build) and deploys `docs/` to GitHub Pages straight from the
   runner, so week at a glance, the daily table and the Live card all move together;
9. once a day, when the committed aggregate is more than 20 hours old, also commits the
   derived record (`data/aggregated_daily_data.xlsx`, `docs/`), so the repo keeps a daily
   snapshot without a 600 KB workbook landing 144 times a day.

The workflow needs three repository secrets (Settings > Secrets and variables > Actions):
`CIETRADE_USER_ID` and `CIETRADE_API_KEY` (the same values as `cietrade.json`), and
`GIST_TOKEN`, a classic personal access token with only the `gist` scope (the built-in
`GITHUB_TOKEN` cannot edit gists). Without `GIST_TOKEN` the dashboards still deploy but the
Live card's gist is not refreshed, and the run prints a warning. A failed poll, or a build
blocked by validation, turns the run red, so GitHub's failed-workflow email is the alarm.
`TZ=America/New_York` in the workflow keeps snapshot timestamps in plant time.

Cadence: GitHub's cron has proven hours late for this repository, so each run dispatches the
next one after an 8-minute wait (the `next` job); the cron only re-seeds the chain if it
breaks. If the Actions tab shows no run in the last 20 minutes, seed it by hand:
`gh workflow run cietrade-poll.yml`.

**One writer.** With the cloud poller enabled, uninstall the Mac's poller and daily job
(`scripts/uninstall_schedule.sh cietrade_poll` and `... daily_update`); a second poller
appending to the same files would make every push conflict. The Monday weekly run stays on
the Mac, or the cloud fallback, and pulls `main` (fast-forward only) before it builds (nothing is fetched by email any more).
Running the poller by hand on the Mac is still fine for a `--dry-run`. `--rebuild` (pilot
page + OneDrive copy) is a Mac-only convenience; the public dashboard has replaced it.

End of Shift hours: each run also pulls the web app's log sheet (`src/labor_sheet.py`) into
`data/labor_entries.xlsx` before building, when the secrets `SHEETS_TOKEN_JSON` (the
read-only Sheets token from a one-time `python3 src/labor_sheet.py --dry-run` on the Mac,
`~/.config/walton/sheets_token.json`) and `WALTON_LABOR_SHEET_ID` (the sheet's ID) exist.
Without them, or if Sheets is down, the run warns and rows carry output only, as before.
The landing file itself stays out of the repo (operator names). See `setup/LABOR_CAPTURE.md`.

`--backfill-posted` fetches every posting since 2026-01-01 (run once; done 2026-09-17).
`--dry-run` calls the API and writes nothing.

## API call budget

cieTrade meters API calls per login, so every call this repository makes is counted.
Everything goes through `cietrade_api.request()`, which appends to an in-process list; a
program flushes it with `cietrade_api.record_calls(<program>)` into
`data/cietrade/api_calls.csv`, one row per day, program and endpoint (calls, failures, rows
returned, milliseconds). The poll run commits the ledger with the poll log. Each poll record
also carries `calls` (attempted this poll), `posted_checked` and `posted_why`.

    python3 src/cietrade_api.py --usage      # calls today, last 7 and 30 days, by endpoint

Who calls what, as of December 2026:

| Program | Endpoint | When | Calls |
|---|---|---|---|
| `cietrade_poll.py` (Actions, every ~10 min) | `ListConvertingJobs` `Status=WORK` | every poll | ~150/day |
| `cietrade_poll.py` | `ListConvertingJobs` `Status=POSTED` | hourly, or when a job leaves the open list | ~30/day (was ~150) |
| `cietrade_inbound.py` (by hand) | `TradingInquiry`, `ListOrders` | each run | 2 |
| `explorations/cietrade_ops/explore.py` (by hand) | many | probing only | — |

Nothing else in this repository calls cieTrade: the daily build, the digest, the dashboards
and the weekly run work from the committed files. Until 2026-12-23 the poller read the
postings on every poll (about 300 calls a day, 8,400 a month); the hourly check brings the
poller to about 180 a day. A new caller must use `request()` and flush the ledger, so the
count stays complete.

## The model — `src/cietrade_model.py`

Observations = manual Converting Inquiry exports (`data/cietrade_exports/`, the history) +
the poller's files. Each open-jobs observation is a snapshot; the pounds a job gains between
two snapshots are credited to the shifts that ran in between (`config.SHIFT_HOURS`, split by
hours when a shift straddles a poll). Jobs without snapshots spread their posted output
evenly over the shift-days they own. Validated against the Aug 3–21 workbooks: 98.8% of
shift-days to the pound. The shift under way at the last poll is *partial*; a shift that
began before the last successful poll and has no job is idle.

**The clock checks the tag.** Each change window is one polling interval wide (it starts at
the last good poll before the change). If its midpoint falls in the tagged shift's hours, or
within `SHIFT_GRACE_MINUTES` (90) after they end, the pounds stay on the tag: crews finish
logging a little into the next shift and that is normal. Beyond the grace, the pounds are
credited to the shift that was on the clock and the shift-day is flagged *reassigned* (seen
on the Grinder: 3rd-shift bales entered on the 2nd-shift job at 4–5 AM). A window on a
Saturday, Sunday or closure day keeps its shift but gets that day's own row, flagged
*weekend*/*closure*, so a Saturday run never inflates Friday or Monday; weekday averages
compare like with like because Saturday only ever compares with Saturdays. A window longer
than `SHIFT_WINDOW_MAX_HOURS` (an outage) cannot be placed and is split by overlap as before.
Every correction is written into the row's Comment, listed in `cietrade_status.json` under
`shift_flags`, shown on the beta Today view for that day, and summarised in the daily email.
`SHIFT_REASSIGN = False` keeps the flags but leaves every pound on its tagged shift.

**One job per machine (untagged).** A converting job whose machine record carries no shift
tag (`EXTRUDER` rather than `EXTRUDER (1ST SHIFT)`) has shift `config.UNTAGGED`: it owns all
three shifts of every day it covers and the clock alone places each window, by its midpoint,
with no grace. Nothing on such a job is ever *reassigned*; weekend and closure rows and the
outage split work as above. Tagged and untagged jobs on one line can overlap during the
changeover: each job's windows land where they belong and the shift-day figure is their sum.
Machine names are matched loosely (case, hyphens and spacing are ignored, so `Auto Tie Baler`
is `AUTO-TIE BALER`), and a record the maps do not know is reported as *ignored (no machine
mapping)* in the run log. The one thing the tag used to buy is the grace: a 1st-shift bale
weighed at 2:05 PM on an untagged job counts for 2nd shift, so the outgoing crew should log
its last items before the hour. Measured on Sep 15 – Nov 9 2026, that grace moved 1.0% of
pounds.

## Into the dashboard — `src/cietrade_daily.py`

From `config.CIETRADE_FROM_DATE` on, every run regenerates one aggregate row per
(date, shift, machine): pounds from the model (per cieTrade line, mapped by
`config.CIETRADE_LINE_TO_MACHINE`), hours / crew / operators / material / comments from
`data/labor_entries.xlsx` when the End of Shift app has an entry. Guillotine keeps the
workbook convention (rolls in as `Actual_Input`, no `Actual_Output`). Rows carry
`Source = cietrade`; weeks that ever get a workbook again win over cieTrade rows.

`src/weekly_update.py --daily --no-commit` runs after every cloud poll: cieTrade rows →
validate → build dashboards, and the workflow deploys the result to
<https://zabdulla.github.io/walton_production/> (classic site under `/classic/`). The Monday weekly run does the
same and then commits and pushes.

## Bale counts and PRN Southeast

**Bales.** cieTrade's `OutputUnits` on a baler job is the number of bales. The model carries it
beside the pounds (`cov["units"]`), so each bale lands on the same shift-day as its weight, and
`cietrade_daily.bale_counts()` writes the counts for `config.BALE_MACHINES` into
`data/cietrade_status.json` (`bales`). The dashboard shows them under the baler's pounds on Today,
Live and Week. A shift-day's count is believed when its pounds per bale fall inside
`config.BALE_LBS_RANGE` (500 to 2,500 lbs); otherwise the count was not entered, or only partly,
and the page shows an estimate marked `≈`: the pounds divided by the machine's typical bale weight
(its own counted shift-days, `BALE_TYPICAL_LBS` until it has 20 counted bales). **For real counts
the bale count has to be entered with each weight on the Auto-Tie Baler job**; since the single
untagged job began on 2026-11-09 almost none have been.

**PRN Southeast.** The poller has always saved every warehouse's open jobs; only Monroe's
(`config.CIETRADE_SITES`) reached the dashboard. `cietrade_daily.prn_southeast()` runs the same
model over `config.PRN_SE_SITES` with `PRN_SE_LINES` (its line is plain `BALER`) and writes
pounds and bales per day, the open job and the latest entries to the status file (`prn_se`). The
dashboard's *PRN Southeast* view renders that; nothing from it enters Monroe's aggregate, plant
totals or live feed. PRN Southeast enters its bales in batches, so pounds count on the day they
were entered in cieTrade, not the day they were baled.

## Weekly routine for the office

- **Post jobs once a week** (any day). The API sees the posting within 10 minutes; nothing else
  changes. Daily figures were already exact from the polls.
- **Open next week's jobs** as before (one per machine and shift). The 1st-shift job is opened
  after the shift ends, which the model understands.
- **Tag bales during the shift they come from.** Up to 90 minutes late is fine; later than
  that, the clock credits the shift that was running and flags it. Weekly totals are unaffected.
- Deploy the End of Shift app (`setup/LABOR_CAPTURE.md`) so hours and operators flow in; until
  then rows carry output only and the validation report warns about output without hours.

## Live feed — `src/cietrade_live.py`

After every poll the poller rewrites `data/cietrade/live.json` (gitignored) and republishes
it to the gist named by `config.LIVE_GIST_ID` through `gh api` (in Actions `GH_TOKEN` is the
`GIST_TOKEN` secret; on a Mac `gh` is already signed in). The dashboard's **Live** card embeds the copy present at build time and then fetches
the gist on load and every five minutes, so the public page is current without a redeploy.

A change is a job's gain between two polls; the window starts at the previous poll (or at
the job's creation for its first sighting), so every entry is placed within one polling
interval. The card shows today's pounds per machine (6 AM to 6 AM), a cumulative curve
with shift bands and yesterday's curve for comparison, and the last 20 changes; a machine
that produced this shift but has been quiet for `LIVE_QUIET_MINUTES` is flagged. Corrections
(a quantity going down) are shown as removed pounds.

To recreate the gist: `gh gist create --filename live.json data/cietrade/live.json`, then put
the id in `config.LIVE_GIST_ID`.

## Inbound dashboard — `src/cietrade_inbound.py`

In cieTrade the purchase order is the promise and the **PR worksheet is the receipt**, with the
receiver's gross / tare / net per grade line. `TradingInquiry` (Status=ALL, DateType=SHIP)
returns those lines with the PO number and date, supplier, receiving warehouse, product, units,
price and posting status; `ListOrders` (Source=PO, Status=OPEN) gives the orders still expected.

    python3 src/cietrade_inbound.py                 # -> reports/inbound.html (local only, gitignored)
    python3 src/cietrade_inbound.py --days 60 --out ~/Desktop/inbound.html

The page filters by warehouse, department, window and open-PO age, and shows weekly lbs by
supplier, loads per day, grade mix, a supplier table (loads, avg load, tare %, PO-to-receipt
lead time, unposted), the inbound due board (open POs with nothing received) and the receipts
log with data flags (no tare, no gross, net > gross, EA/KG units, no PO, received before the
PO). Bulk "Processing Input" adjustment lines booked as PR lines are excluded. The page holds
supplier names and volumes, so it is not copied into `docs/` (the public site) by default.
The full endpoint reference is `explorations/cietrade_ops/API_REFERENCE.md`.

## Daily email — `src/daily_digest.py`

One email about yesterday, sent by the cloud workflow each weekday after 07:00 plant time
(none on Saturday or Sunday; Monday's covers Friday and the complete previous week),
in two parts: week at a glance as a card per shift (pounds by machine and day, week to
date, shift total) and yesterday's three End of Shift reports laid out like the
dashboard's submitted forms. A banner at the top and bottom links to the dashboard, where
every other detail and every chart lives. The email carries no images and nothing is
stored on the site for it.

    python3 src/daily_digest.py                        # preview: reports/digest/<date>.html (gitignored)
    python3 src/daily_digest.py --send --to me@x.com   # send now through the Gmail API

With the repository variable `MAIL_PROVIDER=microsoft` the email goes out from the Outlook
mailbox through Graph instead (secrets `GRAPH_*`, setup/MICROSOFT_365_SETUP.md); the content
is identical. Gmail setup, once, on the Mac (the OAuth client already exists for the weekly fetch):

    python3 src/daily_digest.py --authorize            # browser consent for gmail.send only -> ~/.config/walton/gmail_send_token.json
    gh secret set GMAIL_SEND_TOKEN_JSON < ~/.config/walton/gmail_send_token.json
    gh secret set DIGEST_TO --body "you@plusmaterials.com,them@plusmaterials.com"
    gh secret set DIGEST_BCC --body "quiet@waltonlogistics.com"      # optional blind copies

Recipients are comma-separated; setting a secret replaces the whole list, so include yourself.

`data/digest_state.json` (committed) records the last send so the ten-minute chain sends
exactly once a day; the repository variable `DIGEST_SEND_HOUR` moves the hour.

### Pounds by machine, drawn inside the email

The first card is the dashboard's "Pounds by machine" bars for the day: one bar per machine
in the reading order, 1st / 2nd / 3rd shift shades, a tick at the machine's normal same
weekday and the difference beside the value. No images and no attachments: the bars are
table cells with background colours, so every mail client draws them.

`digest-sample.yml` (Actions tab, "Daily email (sample)") sends one copy of the email from
the runner for a chosen production day to a recipient typed at dispatch, without touching
the once-a-day send. It rebuilds the day's rows from the poll log first, like the 7 AM send.

## Operations

    gh workflow run cietrade-poll.yml             # poll + rebuild + deploy now; runs every 10 min on its own
    gh run list --workflow cietrade-poll.yml -L 5 # recent runs and whether they failed
    tail -1 data/cietrade/polls.jsonl             # last poll on main (after git pull)
    scripts/uninstall_schedule.sh cietrade_poll   # the Mac poller and daily job must stay off
    scripts/uninstall_schedule.sh daily_update    #   while the cloud workflow runs
    python3 src/weekly_update.py --daily --no-commit   # what the cloud builds, locally, without committing
    python3 src/cietrade_daily.py --dry-run       # what the next daily run would write
    python3 explorations/cietrade_pilot/build.py  # rebuild the pilot page by hand
