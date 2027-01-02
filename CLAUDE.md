# walton_production

Production tracking for the Walton / Plus Monroe recycling plant: a GitHub Actions poller
reads cieTrade converting jobs every 10 minutes, the End of Shift log (SharePoint) adds
hours and crew, and the pipeline publishes the dashboards (GitHub Pages) and the 7 AM
email (Outlook). Owner: Zubair (Plus Materials / Walton Logistics). Public repository.

## Commands
- Install: `pip install -r requirements.lock` (the lock is what CI and the runners use; `requirements.txt` is the loose spec)
- All tests: `python -m pytest tests/ -q`
- One test file: `python -m pytest tests/test_<name>.py -q`
- Dashboards from the committed data (the CI compile check): `python src/build_interactive_dashboard.py && python src/build_daily_dashboard.py`
- Full daily rebuild without committing: `python src/weekly_update.py --daily --no-commit`
- Relay-script tests need `node` on the PATH (they run `scripts/end_of_shift_app/Code.gs` under a shim; they skip without it)

## Rules the code doesn't show
- Weights are lbs, from cieTrade's Output Qty. Labor cost is man-hours × `config.LABOR_RATE`; no prices live in this repo.
- Dates and shift cut-offs use America/New_York. Shifts are `config.SHIFT_HOURS` (6-2, 2-10, 10-6); the 3rd shift belongs to the day it started; the production day runs 6 AM to 6 AM.
- cieTrade is read-only from this repo, and metered: every call goes through `cietrade_api.request()` and the caller flushes `cietrade_api.record_calls()` into `data/cietrade/api_calls.csv`, so the count per endpoint stays complete (`python src/cietrade_api.py --usage`). Nothing but the poller may call it on a schedule. Microsoft Graph writes only through `src/eos_fix.py` (one cell of the End of Shift log, `--dry-run` first) and the mail sender. Any new write needs a `--dry-run` path and must be safe to run twice.
- Secrets live in GitHub Actions secrets (and `~/.config/walton/` on the Mac), never in files. This repo is public: no drive or item ids, no email lists, no tokens in code, tests or docs. Use the secret names in `setup/MICROSOFT_365_SETUP.md`.
- Never hand-edit the inputs: `data/cietrade/` (poll log, snapshots, postings), `data/cietrade_exports/`, the SharePoint log workbook. Correct a wrong End of Shift cell with the "End of Shift fix" workflow (`src/eos_fix.py`), not by editing data files.
- Never commit `docs/` builds or `data/aggregated_*.xlsx` from a sandbox; the poll run rebuilds and commits them. `main` receives an automated commit every 10 minutes, so merge `main` into the branch before a PR and expect conflicts only under `data/`.
- Machine names map through `config.line_to_machine()` / `config.CIETRADE_LINE_TO_MACHINE` and the End of Shift form labels through `labor_sheet.normalize_machine()`; display order is `config.MACHINE_ORDER`. A new cieTrade machine record is added to the maps, never special-cased.
- Shift attribution is the clock's job (`cietrade_model.classify_window`). A tagged job keeps a 90-minute grace; an untagged job (one job per machine, shift `config.UNTAGGED`) has none. Do not reintroduce tag-first logic.
- Hours on one machine in one shift above 24 (machine) or 48 (man) are typos (`labor_sheet.plausible_hours`): left out, pounds kept, row flagged. Keep the form (`Index.html`, `Code.gs`) and the reader in agreement when the limits change.
- State costs up front before proposing anything that bills (paid tiers, API usage).

## How work gets done here
- Small, tested changes: write or extend the test first for anything in `src/`, run the full suite, then read your own diff adversarially before pushing.
- Never commit until everything that can be tested has been. Workflow YAML gets a parse check; Apps Script changes get the node shim tests and a note that the relay needs a new deployment version.
- Pull requests are squash-merged into `main`; after a merge, merge `main` back into the work branch. Never force-push a shared branch; the old history is kept under `archive/` refs if it is ever replaced.
- Changes to the relay (`scripts/end_of_shift_app/`) are not live until Zubair publishes a new version in Apps Script; say so in the PR.
- The daily email and the dashboards are the deliverables: when a change touches them, send a sample (`digest-sample.yml`) or render the page before calling the work done.
