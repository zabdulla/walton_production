"""Read End-of-Shift submissions from the Google Sheet the web app logs to.

The web app (``scripts/end_of_shift_app/``) writes one row per machine to an
``Entries`` tab and one row per report to a ``Submissions`` tab (shift notes live
there). This module pulls both through the Sheets API and lands the rows in
``data/labor_entries.xlsx`` via ``labor_entries.record``. A Google Forms
response sheet (``scripts/create_labor_form.gs``) is read the same way — the
columns are matched by their headings, not their position.

Setup (once):
  1. Deploy the form; note the linked spreadsheet's ID (the long token in its URL).
  2. Save it: ``~/.config/walton/labor_sheet.json`` -> {"spreadsheet_id": "...", "range": "Form Responses 1"}
     (or export WALTON_LABOR_SHEET_ID).
  3. First run opens a browser once to grant read-only Sheets access; the token is
     stored separately from the Gmail token so neither login clobbers the other.

Usage:
    python3 src/labor_sheet.py                       # pull and land
    python3 src/labor_sheet.py --dry-run             # show what would land
    python3 src/labor_sheet.py --from-csv responses.csv   # a Forms CSV export, no API
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

import pandas as pd

from config import WALTON_CONFIG_DIR, eos_source
from labor_entries import (
    LABOR_ENTRIES_PATH, empty_entries, empty_notes, make_entry, normalize_machine,
    normalize_shift, parse_operators, record, to_number,
)

SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
CREDENTIALS_PATH = WALTON_CONFIG_DIR / "gmail_credentials.json"   # same OAuth client as Gmail
TOKEN_PATH = WALTON_CONFIG_DIR / "sheets_token.json"
SETTINGS_PATH = WALTON_CONFIG_DIR / "labor_sheet.json"
DEFAULT_RANGE = "Entries"
NOTES_RANGE = "Submissions"

# Form question titles (prefix-matched on their slug) -> field
FIELD_PREFIXES = [
    ("timestamp", "timestamp"), ("date", "date"), ("shift", "shift"), ("machine", "machine"),
    ("machinehours", "machine_hours"), ("totalmanhours", "man_hours"), ("manhours", "man_hours"),
    ("operator", "operators"), ("material", "material"), ("comment", "comment"),
    ("shiftnote", "shift_note"), ("anythingelse", "shift_note"),
    ("downtimeminutes", "downtime_minutes"), ("downtimereason", "downtime_reason"),
    ("submittedby", "submitted_by"), ("submissionid", "submission_id"),
]


def _slug(text: object) -> str:
    import re
    return re.sub(r"[^a-z0-9]", "", str(text or "").lower())


def map_columns(columns: list[str]) -> dict[str, str]:
    """Form header -> field name. Longer prefixes win ('machinehours' before 'machine')."""
    out: dict[str, str] = {}
    for col in columns:
        key = _slug(col)
        best = None
        for prefix, field in FIELD_PREFIXES:
            if key.startswith(prefix) and (best is None or len(prefix) > len(best[0])):
                best = (prefix, field)
        if best and best[1] not in out.values():
            out[col] = best[1]
    return out


def _text(v: object) -> str | None:
    if v is None:
        return None
    t = str(v).strip()
    return t if t and t != "nan" else None


# One machine cannot run more than a day in a shift, and six people for a whole shift
# is 48 man-hours; anything above is a typo (7725 typed for 7.25 cost $193,000 of
# labor in Oct 2026). The hours are left out, the pounds stay, the row is marked.
MAX_MACHINE_HOURS = 24.0
MAX_MAN_HOURS = 48.0
TYPO_NOTE = "left out as a typo"


def plausible_hours(machine_hours: float | None, man_hours: float | None) -> tuple[float | None, float | None, list[str]]:
    """(machine_hours, man_hours, reasons): implausible figures become None and are named."""
    reasons = []
    if machine_hours is not None and machine_hours > MAX_MACHINE_HOURS:
        reasons.append(f"machine hours {machine_hours:g} {TYPO_NOTE}")
        machine_hours = None
    if man_hours is not None and man_hours > MAX_MAN_HOURS:
        reasons.append(f"man hours {man_hours:g} {TYPO_NOTE}")
        man_hours = None
    return machine_hours, man_hours, reasons


def responses_to_entries(df: pd.DataFrame, source: str = "form") -> tuple[pd.DataFrame, pd.DataFrame]:
    """Normalise raw rows (web-app Entries tab or a Forms sheet) into the landing schema.

    Rows are sorted by their timestamp first so that when a shift is re-submitted
    the later rows replace the earlier ones in ``labor_entries.record``.
    """
    cols0 = map_columns(list(df.columns))
    ts_col = next((c for c, f in cols0.items() if f == "timestamp"), None)
    if ts_col is not None:
        df = df.assign(_ts=pd.to_datetime(df[ts_col], errors="coerce")).sort_values("_ts", kind="stable").drop(columns="_ts")
    cols = map_columns(list(df.columns))
    rows, notes = [], []
    for _, r in df.iterrows():
        get = lambda f: next((r[c] for c, fld in cols.items() if fld == f), None)
        date = pd.to_datetime(get("date"), errors="coerce")
        if pd.isna(date):
            date = pd.to_datetime(get("timestamp"), errors="coerce")
        date_s = date.strftime("%Y-%m-%d") if not pd.isna(date) else None
        shift = normalize_shift(get("shift"))
        captured = str(get("timestamp") or "")
        machine = normalize_machine(get("machine"))
        if machine is not None or to_number(get("machine_hours")) is not None:
            mh, man, typos = plausible_hours(to_number(get("machine_hours")), to_number(get("man_hours")))
            comment = _text(get("comment"))
            if typos:
                comment = "; ".join(["End of Shift: " + ", ".join(typos)] + ([comment] if comment else []))
            rows.append(make_entry(
                Date=date_s, Shift=shift, Machine_Name=machine,
                Machine_Hours=mh, Man_Hours=man,
                Operator=parse_operators(get("operators")), Material=_text(get("material")),
                Comment=comment,
                Downtime_Minutes=to_number(get("downtime_minutes")),
                Downtime_Reason=_text(get("downtime_reason")),
                Source=source, Confidence=1.0,
                Needs_Review=(machine is None or date_s is None or shift is None or bool(typos)),
                Captured_At=captured, Submitted_By=_text(get("submitted_by")),
            ))
        note = get("shift_note")
        if note is not None and str(note).strip() and str(note).strip() != "nan":
            notes.append({"Date": date_s, "Shift": shift, "Note": str(note).strip(), "Source": source, "Captured_At": captured})
    return (pd.DataFrame(rows) if rows else empty_entries(), pd.DataFrame(notes) if notes else empty_notes())


def get_sheets_service() -> Any:
    from google.auth.transport.requests import Request
    from google.oauth2.credentials import Credentials
    from google_auth_oauthlib.flow import InstalledAppFlow
    from googleapiclient.discovery import build

    creds = None
    if TOKEN_PATH.exists():
        creds = Credentials.from_authorized_user_file(str(TOKEN_PATH), SCOPES)
    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            if not CREDENTIALS_PATH.exists():
                raise FileNotFoundError(f"OAuth client file not found at {CREDENTIALS_PATH}")
            flow = InstalledAppFlow.from_client_secrets_file(str(CREDENTIALS_PATH), SCOPES)
            creds = flow.run_local_server(port=0)
        TOKEN_PATH.write_text(creds.to_json())
        TOKEN_PATH.chmod(0o600)
    return build("sheets", "v4", credentials=creds, cache_discovery=False)


def read_responses(service: Any, spreadsheet_id: str, sheet_range: str = DEFAULT_RANGE) -> pd.DataFrame:
    values = service.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id, range=sheet_range, valueRenderOption="UNFORMATTED_VALUE",
        dateTimeRenderOption="FORMATTED_STRING",
    ).execute().get("values", [])
    if not values:
        return pd.DataFrame()
    header, body = values[0], values[1:]
    width = len(header)
    body = [row + [None] * (width - len(row)) for row in body]
    return pd.DataFrame(body, columns=header)


def submissions_to_notes(df: pd.DataFrame, source: str = "form") -> pd.DataFrame:
    """Shift notes from the web app's Submissions tab (one row per report)."""
    if df is None or df.empty:
        return empty_notes()
    cols = map_columns(list(df.columns))
    out = []
    for _, r in df.iterrows():
        get = lambda f: next((r[c] for c, fld in cols.items() if fld == f), None)
        note = _text(get("shift_note"))
        if not note:
            continue
        date = pd.to_datetime(get("date"), errors="coerce")
        out.append({"Date": date.strftime("%Y-%m-%d") if not pd.isna(date) else None,
                    "Shift": normalize_shift(get("shift")), "Note": note, "Source": source,
                    "Captured_At": str(get("timestamp") or "")})
    return pd.DataFrame(out) if out else empty_notes()


def fetch_from_workbook() -> tuple[pd.DataFrame, pd.DataFrame]:
    """EOS_SOURCE=microsoft: the Entries and Submissions sheets of the Excel log in SharePoint."""
    import eos_workbook
    from graph_client import GraphClient
    return eos_workbook.fetch(GraphClient.from_env())


def load_settings() -> tuple[str | None, str]:
    sid = os.environ.get("WALTON_LABOR_SHEET_ID")
    rng = DEFAULT_RANGE
    if SETTINGS_PATH.exists():
        cfg = json.loads(SETTINGS_PATH.read_text())
        sid = sid or cfg.get("spreadsheet_id")
        rng = cfg.get("range", rng)
    return sid, rng


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--from-csv", type=Path, help="Read an Entries/Forms CSV export instead of the API")
    ap.add_argument("--notes-csv", type=Path, help="Optional Submissions CSV export (shift notes)")
    ap.add_argument("--sheet-id", help="Override the spreadsheet ID")
    ap.add_argument("--range", dest="sheet_range", help="Sheet/range to read")
    ap.add_argument("--output", type=Path, default=LABOR_ENTRIES_PATH)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    notes_raw = None
    if args.from_csv:
        raw = pd.read_csv(args.from_csv)
        if args.notes_csv:
            notes_raw = pd.read_csv(args.notes_csv)
    elif eos_source() == "microsoft":
        raw, notes_raw = fetch_from_workbook()
    else:
        sid, rng = load_settings()
        sid = args.sheet_id or sid
        rng = args.sheet_range or rng
        if not sid:
            print("No spreadsheet configured. Set WALTON_LABOR_SHEET_ID or write "
                  f"{SETTINGS_PATH} with {{\"spreadsheet_id\": ...}}", file=sys.stderr)
            return 2
        service = get_sheets_service()
        raw = read_responses(service, sid, rng)
        try:
            notes_raw = read_responses(service, sid, NOTES_RANGE)
        except Exception:  # a Forms sheet has no Submissions tab; notes come from its rows instead
            notes_raw = None
    entries, notes = responses_to_entries(raw)
    if notes_raw is not None and len(notes_raw):
        notes = pd.concat([notes, submissions_to_notes(notes_raw)], ignore_index=True)
    full_read = not args.from_csv                                     # the API/workbook pull is the whole log; a CSV may be a slice
    result = record(entries, notes, path=args.output, dry_run=args.dry_run, replace_sources=full_read)
    print(f"{'[dry-run] ' if args.dry_run else ''}{result['new_entries']} submission(s) -> "
          f"{result['total_entries']} entries on file ({result['needs_review']} need review), "
          f"{result['total_notes']} shift notes")
    typos = entries[entries["Comment"].astype(str).str.contains(TYPO_NOTE, na=False)] if len(entries) else entries
    for r in typos.itertuples(index=False):
        print(f"::warning::End of Shift typo: {r.Date} {r.Shift} {r.Machine_Name} — {r.Comment} "
              f"(fix it with the 'End of Shift fix' workflow or in the log workbook)")
    if args.dry_run and len(entries):
        print(entries.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
