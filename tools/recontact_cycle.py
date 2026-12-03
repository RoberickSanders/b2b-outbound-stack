#!/usr/bin/env python3
"""Queue a fresh angle for contacts who went quiet.

Selects leads whose last touch (last_touch, else sent_date) is between
30 and 60 days ago, inclusive. The window is configurable. Replied leads are
left alone. Unsubscribes and bounces are always left alone.

Out-of-office replies are not treated as a real reply. When their requeue_on
date has arrived they are queued even if the original send was recent.

Dry-run is the default. --apply updates status to queued and notes a fresh
angle. sent_date is never modified.
"""

import argparse
import csv
import sys
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ops_config import exclusion_reason, recontact_window

_CLOSED_REPLIES = {"positive", "objection", "not_now", "wrong_person", "unsubscribe", "bounce", "bounced"}


def parse_day(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _as_date(value):
    found = parse_day(value)
    if found:
        return found
    return datetime.now(timezone.utc).date()


def select_recontact(leads, *, today=None, min_days=None, max_days=None):
    if min_days is None or max_days is None:
        default_lo, default_hi = recontact_window()
        if min_days is None:
            min_days = default_lo
        if max_days is None:
            max_days = default_hi
    min_days = int(min_days)
    max_days = int(max_days)
    if min_days < 0 or max_days < min_days:
        raise ValueError("window must satisfy 0 <= min_days <= max_days")
    today = _as_date(today)

    picked = []
    seen = set()
    skipped = {"excluded": 0, "replied": 0, "outside_window": 0, "no_touch": 0, "duplicate": 0, "ooo_waiting": 0}
    for lead in leads or []:
        if not isinstance(lead, dict):
            continue
        email = (lead.get("email") or "").strip().lower()
        if email and email in seen:
            skipped["duplicate"] += 1
            continue
        if exclusion_reason(lead):
            skipped["excluded"] += 1
            continue
        status = str(lead.get("status") or "").strip().lower()
        category = str(lead.get("reply_category") or "").strip().lower()
        if category in _CLOSED_REPLIES or status == "replied":
            skipped["replied"] += 1
            continue
        if category == "out_of_office" or status == "ooo":
            requeue = parse_day(lead.get("requeue_on"))
            # A missing return date means the hold already lapsed.
            if requeue is None or requeue <= today:
                touch = parse_day(lead.get("last_touch") or lead.get("sent_date"))
                row = dict(lead)
                row["email"] = email
                row["queue_reason"] = "ooo_requeue"
                row["age_days"] = (today - touch).days if touch else None
                picked.append(row)
                if email:
                    seen.add(email)
                continue
            skipped["ooo_waiting"] += 1
            continue
        touch = parse_day(lead.get("last_touch") or lead.get("sent_date"))
        if not touch:
            skipped["no_touch"] += 1
            continue
        age = (today - touch).days
        if age < min_days or age > max_days:
            skipped["outside_window"] += 1
            continue
        row = dict(lead)
        row["email"] = email
        row["age_days"] = age
        row["queue_reason"] = "quiet_window"
        picked.append(row)
        if email:
            seen.add(email)

    return {
        "leads": picked,
        "min_days": min_days,
        "max_days": max_days,
        "today": today.isoformat(),
        "skipped": skipped,
    }


def apply_recontact(conn, leads):
    """Set status to queued. Leave sent_date alone. Skip closed leads."""
    from master_db import ensure_schema
    ensure_schema(conn)
    now = datetime.now(timezone.utc).isoformat()
    queued = 0
    for lead in leads:
        email = (lead.get("email") or "").strip().lower()
        if not email:
            continue
        row = conn.execute(
            "SELECT status, notes, sent_date FROM leads WHERE LOWER(email)=?",
            (email,),
        ).fetchone()
        if not row:
            continue
        status = (row["status"] or "").lower()
        if status in {"replied", "unsubscribed", "bounced"}:
            continue
        notes = row["notes"] or ""
        if "fresh_angle" not in notes:
            notes = f"{notes}; fresh_angle".strip("; ").strip()
        before = row["sent_date"]
        conn.execute(
            "UPDATE leads SET status='queued', notes=?, date_updated=? WHERE LOWER(email)=?",
            (notes, now, email),
        )
        after = conn.execute(
            "SELECT sent_date FROM leads WHERE LOWER(email)=?",
            (email,),
        ).fetchone()
        if after and after["sent_date"] != before:
            raise RuntimeError("sent_date changed during recontact apply")
        queued += 1
    conn.commit()
    return {"queued": queued, "sent_date_preserved": True}


def load_leads_from_db(conn, client=None):
    from master_db import ensure_schema
    ensure_schema(conn)
    sql = """SELECT email, first_name, last_name, company, title, status, sent_date,
                    last_touch, requeue_on, reply_category, mv_result, client, niche
             FROM leads"""
    params = []
    if client:
        sql += " WHERE client=?"
        params.append(client)
    return [dict(row) for row in conn.execute(sql, params)]


def _read_csv(path):
    with open(path, newline="", encoding="utf-8", errors="replace") as handle:
        return list(csv.DictReader(handle))


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Queue quiet contacts for a fresh angle. Dry-run unless --apply."
    )
    parser.add_argument("--db", default="", help="master_leads.db path. Default is the repo DB.")
    parser.add_argument("--input", help="CSV of leads, used instead of the database")
    parser.add_argument("--client", default="")
    parser.add_argument("--min-days", type=int, default=None)
    parser.add_argument("--max-days", type=int, default=None)
    parser.add_argument("--as-of", default="", help="YYYY-MM-DD. Default is today.")
    parser.add_argument("--apply", action="store_true",
                        help="Write status=queued. Off by default. Never changes sent_date.")
    parser.add_argument("--dry-run", action="store_true", help="Force a preview even if --apply is set.")
    args = parser.parse_args(argv)

    if args.input:
        leads = _read_csv(args.input)
    else:
        from master_db import connect
        conn = connect(args.db or None)
        try:
            leads = load_leads_from_db(conn, client=args.client or None)
        finally:
            conn.close()

    try:
        result = select_recontact(
            leads,
            today=args.as_of or None,
            min_days=args.min_days,
            max_days=args.max_days,
        )
    except ValueError as exc:
        print(f"recontact: {exc}")
        return 2

    apply = bool(args.apply) and not args.dry_run
    print(
        f"recontact: eligible={len(result['leads'])} window={result['min_days']}-{result['max_days']} "
        f"as_of={result['today']} apply={apply}"
    )
    for lead in result["leads"]:
        print(f"  {lead.get('email')} reason={lead.get('queue_reason')} age={lead.get('age_days')}")
    if not apply:
        print("dry-run: nothing queued")
        return 0
    if args.input and not args.db:
        print("apply needs --db when leads come from --input")
        return 2
    from master_db import connect
    conn = connect(args.db or None)
    try:
        written = apply_recontact(conn, result["leads"])
    finally:
        conn.close()
    print(f"queued={written['queued']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
