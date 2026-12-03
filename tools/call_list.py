#!/usr/bin/env python3
"""Export a call list from positive replies and the people who were emailed.

CSV only. There is no dialer. Every row gets booking_target, set to a
configurable number of days after the export date (default 2).

Positive replies come first. The emailed list fills in behind them. The same
email is listed once. Unsubscribes and bounces are left off both sources.
Catch-all addresses stay on the list with catch_all=1 so the caller can see
the address was never proven, but a positive reply is still a person who wrote.
"""

import argparse
import csv
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from decision_makers import is_catch_all
from ops_config import booking_days, exclusion_reason

COLUMNS = [
    "first_name",
    "last_name",
    "email",
    "company",
    "title",
    "phone",
    "list_source",
    "booking_target",
    "catch_all",
    "campaign",
]


def _as_date(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if value:
        return date.fromisoformat(str(value)[:10])
    return datetime.now(timezone.utc).date()


def _row(source, booking_target):
    email = (source.get("email") or "").strip().lower()
    return {
        "first_name": source.get("first_name") or "",
        "last_name": source.get("last_name") or "",
        "email": email,
        "company": source.get("company") or source.get("company_name") or "",
        "title": source.get("title") or "",
        "phone": source.get("phone") or "",
        "list_source": source.get("list_source") or "",
        "booking_target": booking_target,
        "catch_all": 1 if is_catch_all(source) else 0,
        "campaign": source.get("campaign") or source.get("draft_campaign") or "",
    }


def _positive(reply):
    category = str(reply.get("category") or reply.get("reply_category") or "").strip().lower()
    if category and category not in {"positive", "hot", "interested"}:
        return False
    # A file of positive replies may omit the category. An explicit non-positive is out.
    return True


def build_call_list(positive_replies, emailed, *, as_of=None, days=None):
    as_of = _as_date(as_of)
    days = booking_days() if days is None else int(days)
    if days < 0:
        raise ValueError("booking target days cannot be negative")
    target = (as_of + timedelta(days=days)).isoformat()
    seen = set()
    rows = []
    skipped = {"excluded": 0, "duplicate": 0, "not_positive": 0, "blank": 0}

    def add(source, list_source):
        if exclusion_reason(source):
            skipped["excluded"] += 1
            return
        email = (source.get("email") or "").strip().lower()
        if not email or "@" not in email:
            skipped["blank"] += 1
            return
        if email in seen:
            skipped["duplicate"] += 1
            return
        seen.add(email)
        payload = dict(source)
        payload["list_source"] = list_source
        rows.append(_row(payload, target))

    for reply in positive_replies or []:
        if not _positive(reply):
            skipped["not_positive"] += 1
            continue
        add(reply, "positive_reply")
    for lead in emailed or []:
        add(lead, "emailed")

    return {
        "rows": rows,
        "booking_target": target,
        "booking_days": days,
        "skipped": skipped,
    }


def write_csv(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def record_targets(conn, rows):
    """Stamp booking_target on leads that already exist. Does not touch sent_date."""
    from master_db import ensure_schema, update_lead_fields
    ensure_schema(conn)
    for row in rows:
        update_lead_fields(conn, row["email"], {"booking_target": row["booking_target"]})
    conn.commit()


def _read(path):
    if not path:
        return []
    path = Path(path)
    if not path.is_file():
        raise SystemExit(f"not found: {path}")
    if path.suffix.lower() == ".json":
        import json
        data = json.loads(path.read_text())
        if isinstance(data, dict):
            return data.get("rows") or data.get("leads") or data.get("replies") or []
        return data
    with path.open(newline="", encoding="utf-8", errors="replace") as handle:
        return list(csv.DictReader(handle))


def main(argv=None):
    parser = argparse.ArgumentParser(description="Export a call list CSV. No dialer.")
    parser.add_argument("--replies", help="Positive replies, CSV or JSON")
    parser.add_argument("--emailed", help="People who were emailed, CSV or JSON")
    parser.add_argument("--out", help="CSV path. Omit to preview only.")
    parser.add_argument("--as-of", default="", help="YYYY-MM-DD export date")
    parser.add_argument("--days", type=int, default=None, help="Days until booking_target. Default 2.")
    parser.add_argument("--record", action="store_true", help="Stamp booking_target on the local DB.")
    parser.add_argument("--db", default="")
    parser.add_argument("--dry-run", action="store_true", help="Preview only. Do not write.")
    args = parser.parse_args(argv)

    built = build_call_list(
        _read(args.replies),
        _read(args.emailed),
        as_of=args.as_of or None,
        days=args.days,
    )
    print(
        f"call-list: rows={len(built['rows'])} booking_target={built['booking_target']} "
        f"skipped_excluded={built['skipped']['excluded']} "
        f"skipped_duplicate={built['skipped']['duplicate']}"
    )
    if args.dry_run or not args.out:
        print("dry-run: no csv written")
        return 0
    write_csv(args.out, built["rows"])
    print(f"wrote {args.out}")
    if args.record:
        from master_db import connect
        conn = connect(args.db or None)
        try:
            record_targets(conn, built["rows"])
        finally:
            conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
