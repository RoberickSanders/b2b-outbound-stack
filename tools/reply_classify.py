#!/usr/bin/env python3
"""Classify a reply and, only when asked, alert Slack on positives.

Categories: positive, objection, not now, wrong person, unsubscribe, out of
office. The cheap model comes from llm_router.light_complete. With no key,
or when the model returns junk, a small rule fallback is used so a dry run
still finishes.

Bounces are detected before the model and closed as bounced. They are not
alerted and not re-queued. Unsubscribes close the lead. Out-of-office is not
a real reply: the lead is queued again for the return date, or a configurable
number of days out. A lead that is already unsubscribed or bounced stays
closed. Duplicate replies for one email are collapsed to the latest.

Nothing is posted unless --alert and a webhook are both set. --dry-run
disables the post and the database write.
"""

import argparse
import json
import re
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ops_config import exclusion_reason, ooo_requeue_days

CATEGORIES = (
    "positive",
    "objection",
    "not_now",
    "wrong_person",
    "unsubscribe",
    "out_of_office",
)

_ALIASES = {
    "positive": "positive",
    "hot": "positive",
    "interested": "positive",
    "question": "positive",
    "yes": "positive",
    "objection": "objection",
    "not_now": "not_now",
    "not now": "not_now",
    "not_interested": "not_now",
    "not interested": "not_now",
    "oof": "out_of_office",
    "ooo": "out_of_office",
    "out_of_office": "out_of_office",
    "out of office": "out_of_office",
    "wrong_person": "wrong_person",
    "wrong person": "wrong_person",
    "unsubscribe": "unsubscribe",
    "unsubscribed": "unsubscribe",
}

_BOUNCE_RE = re.compile(
    r"(mailer-daemon|delivery status notification|undeliverable|address not found|"
    r"550 5\.1\.1|user unknown|mailbox unavailable)",
    re.I,
)
_UNSUB_RE = re.compile(r"\b(unsubscribe|remove me|stop emailing|take me off)\b", re.I)
_OOO_RE = re.compile(
    r"(out of (the )?office|automatic reply|auto-?reply|\booo\b|away until|on leave)",
    re.I,
)
_WRONG_RE = re.compile(
    r"(wrong person|no longer (with|at)|left the company|not the right person)",
    re.I,
)
_NOT_NOW_RE = re.compile(
    r"(not now|next quarter|circle back|not a good time|maybe later|busy until)",
    re.I,
)
_POSITIVE_RE = re.compile(
    r"(let'?s talk|book a (call|time)|send (a )?calendar|i('m| am) interested|"
    r"sounds good|yes,? let)",
    re.I,
)
_OBJECTION_RE = re.compile(
    r"(too expensive|no budget|already have|not a fit|not interested|we handle this)",
    re.I,
)
_DATE_RE = re.compile(r"\b(20\d{2}-\d{2}-\d{2})\b")

_SYSTEM = (
    "Classify one cold-email reply. "
    "Return JSON only with keys category and summary. "
    "category must be one of: positive, objection, not_now, wrong_person, "
    "unsubscribe, out_of_office. "
    "summary is one short sentence. No preamble."
)


def normalize_category(value):
    key = str(value or "").strip().lower().replace("-", "_")
    if key in _ALIASES:
        return _ALIASES[key]
    key = key.replace("_", " ")
    return _ALIASES.get(key, "")


def _parse_model_json(raw):
    text = (raw or "").strip()
    text = re.sub(r"^```(?:json)?\s*", "", text)
    text = re.sub(r"\s*```$", "", text)
    start = text.find("{")
    end = text.rfind("}")
    if start < 0 or end <= start:
        raise ValueError("no json object")
    return json.loads(text[start:end + 1])


def heuristic(text):
    body = text or ""
    if _BOUNCE_RE.search(body):
        return {"category": "bounce", "summary": "Delivery failure, not a person writing back."}
    if _UNSUB_RE.search(body):
        return {"category": "unsubscribe", "summary": "Asked to be removed."}
    if _OOO_RE.search(body):
        return {"category": "out_of_office", "summary": "Out of office."}
    if _WRONG_RE.search(body):
        return {"category": "wrong_person", "summary": "Not the right person."}
    if _NOT_NOW_RE.search(body):
        return {"category": "not_now", "summary": "Not now."}
    if _POSITIVE_RE.search(body):
        return {"category": "positive", "summary": "Wants to talk."}
    if _OBJECTION_RE.search(body):
        return {"category": "objection", "summary": "Pushed back on the offer."}
    return {"category": "not_now", "summary": "No clear ask. Left closed as not now so it is not treated as a yes."}


def classify_reply(text, complete=None):
    """Return category, summary, source. complete(system, user) -> str is injectable."""
    if _BOUNCE_RE.search(text or ""):
        found = heuristic(text)
        found["source"] = "rule"
        return found
    if complete is None:
        def complete(system, user):
            from llm_router import light_complete
            return light_complete(system, user, max_tokens=200)
    try:
        raw = complete(_SYSTEM, (text or "")[:2000])
        parsed = _parse_model_json(raw)
        category = normalize_category(parsed.get("category"))
        if category not in CATEGORIES:
            raise ValueError("category not in the six-way set")
        summary = str(parsed.get("summary") or "").strip() or heuristic(text)["summary"]
        return {"category": category, "summary": summary, "source": "llm"}
    except Exception:
        found = heuristic(text)
        found["source"] = "heuristic"
        return found


def parse_return_date(text, today):
    """ISO date mentioned in an out-of-office note, else None."""
    match = _DATE_RE.search(text or "")
    if not match:
        return None
    try:
        found = date.fromisoformat(match.group(1))
    except ValueError:
        return None
    if found < today:
        return None
    return found


def requeue_on(text, today=None, delay_days=None):
    today = today or datetime.now(timezone.utc).date()
    if isinstance(today, datetime):
        today = today.date()
    found = parse_return_date(text, today)
    if found:
        return found.isoformat()
    delay = ooo_requeue_days() if delay_days is None else int(delay_days)
    return (today + timedelta(days=delay)).isoformat()


def decide_action(category, lead):
    """What to do with the lead. Closed leads are never reopened."""
    closed = exclusion_reason(lead or {})
    if closed:
        return "exclude"
    if category == "bounce":
        return "suppress_bounce"
    if category == "unsubscribe":
        return "suppress_unsub"
    if category == "out_of_office":
        return "requeue"
    if category == "positive":
        return "close_positive"
    if category in {"objection", "not_now", "wrong_person"}:
        return "close_replied"
    return "close_replied"


def maybe_alert(result, *, enabled, webhook, poster):
    if result.get("category") != "positive":
        return {"posted": False, "reason": "not_positive"}
    if result.get("action") == "exclude":
        return {"posted": False, "reason": "excluded"}
    if not enabled:
        return {"posted": False, "reason": "alerts_disabled"}
    if not webhook:
        return {"posted": False, "reason": "no_webhook"}
    who = result.get("first_name") or "Someone"
    company = result.get("company") or "their company"
    text = f"Positive reply from {who} at {company}. {result.get('summary') or ''}".strip()
    poster(webhook, {"text": text})
    return {"posted": True, "reason": "ok"}


def _dedupe_latest(items):
    """One row per email. The latest received_at wins. Blank dates sort first."""
    best = {}
    order = []
    for item in items or []:
        email = (item.get("email") or "").strip().lower()
        key = email or f"row-{len(order)}"
        if key not in best:
            order.append(key)
            best[key] = item
            continue
        old = str(best[key].get("received_at") or "")
        new = str(item.get("received_at") or "")
        if new >= old:
            best[key] = item
    return [best[key] for key in order]


def _as_date(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if value:
        return date.fromisoformat(str(value)[:10])
    return datetime.now(timezone.utc).date()


def classify_batch(items, *, complete=None, alert=False, webhook=None, poster=None,
                   today=None, delay_days=None):
    today = _as_date(today)
    results = []
    for item in _dedupe_latest(items):
        text = item.get("text") or item.get("reply_text") or ""
        result = classify_reply(text, complete=complete)
        result["email"] = (item.get("email") or "").strip().lower()
        result["first_name"] = item.get("first_name") or ""
        result["company"] = item.get("company") or ""
        result["campaign"] = item.get("campaign") or ""
        result["action"] = decide_action(result["category"], item)
        if result["action"] == "requeue":
            result["requeue_on"] = requeue_on(text, today=today, delay_days=delay_days)
        else:
            result["requeue_on"] = None
        result["alert"] = maybe_alert(
            result, enabled=alert, webhook=webhook, poster=poster,
        )
        results.append(result)
    return results


def persist_results(conn, results):
    """Write reply rows and lead status. Never changes sent_date."""
    from master_db import ensure_schema, insert_reply, update_lead_fields
    ensure_schema(conn)
    for result in results:
        email = result.get("email")
        if not email:
            continue
        action = result.get("action")
        fields = {"reply_category": result.get("category")}
        if action == "suppress_bounce":
            fields["status"] = "bounced"
        elif action == "suppress_unsub":
            fields["status"] = "unsubscribed"
        elif action == "requeue":
            fields["status"] = "queued"
            fields["requeue_on"] = result.get("requeue_on")
        elif action in {"close_positive", "close_replied"}:
            fields["status"] = "replied"
        elif action == "exclude":
            fields = {"reply_category": result.get("category")}
        if action != "exclude":
            # Do not reopen a closed lead. update_lead_fields enforces that
            # when the caller passes protect_closed.
            update_lead_fields(conn, email, fields, protect_closed=True)
        else:
            update_lead_fields(conn, email, {"reply_category": result.get("category")}, protect_closed=True)
        insert_reply(
            conn,
            email=email,
            category=result.get("category"),
            summary=result.get("summary"),
            campaign=result.get("campaign"),
            requeue_on=result.get("requeue_on"),
            slack_posted=1 if (result.get("alert") or {}).get("posted") else 0,
        )
    conn.commit()


def store_triage_result(reply, classification, db_path=None):
    """Hook for reply_triage. Maps its labels, updates the DB, never posts."""
    category = normalize_category(classification.get("category"))
    if not category:
        category = heuristic(reply.get("reply_text") or "").get("category")
    item = {
        "email": reply.get("lead_email") or reply.get("email"),
        "text": reply.get("reply_text") or "",
        "first_name": reply.get("first_name") or "",
        "company": reply.get("company") or "",
        "campaign": reply.get("campaign_name") or "",
        "status": reply.get("status") or "",
    }
    # Use the mapped category directly so we do not spend a second model call.
    result = {
        "email": (item["email"] or "").lower(),
        "category": category if category in CATEGORIES or category == "bounce" else "not_now",
        "summary": classification.get("summary") or "",
        "source": "triage",
        "first_name": item["first_name"],
        "company": item["company"],
        "campaign": item["campaign"],
    }
    result["action"] = decide_action(result["category"], item)
    if result["action"] == "requeue":
        result["requeue_on"] = requeue_on(item["text"])
    else:
        result["requeue_on"] = None
    result["alert"] = {"posted": False, "reason": "alerts_disabled"}
    from master_db import connect
    conn = connect(db_path)
    try:
        persist_results(conn, [result])
    finally:
        conn.close()
    return result


def _load_items(path):
    path = Path(path)
    if path.suffix.lower() == ".csv":
        import csv
        rows = list(csv.DictReader(path.open(encoding="utf-8", errors="replace")))
        for row in rows:
            row.setdefault("text", row.get("reply_text") or row.get("body") or "")
        return rows
    data = json.loads(path.read_text())
    if isinstance(data, dict):
        return data.get("replies") or data.get("items") or []
    return data


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Classify replies. Slack alerts and DB writes are off unless you opt in."
    )
    parser.add_argument("--input", required=True, help="JSON or CSV of replies")
    parser.add_argument("--alert", action="store_true",
                        help="Post positives to Slack. Requires SLACK_REPLY_WEBHOOK or --webhook.")
    parser.add_argument("--webhook", default="", help="Slack incoming webhook. Overrides the env var.")
    parser.add_argument("--record", action="store_true", help="Write categories onto the local lead DB.")
    parser.add_argument("--db", default="", help="SQLite path for --record.")
    parser.add_argument("--as-of", default="", help="YYYY-MM-DD, used for out-of-office requeue dates.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print only. No webhook and no database write.")
    args = parser.parse_args(argv)

    import os
    items = _load_items(args.input)
    webhook = args.webhook or os.environ.get("SLACK_REPLY_WEBHOOK", "")
    alert = bool(args.alert) and not args.dry_run
    record = bool(args.record) and not args.dry_run

    def poster(url, body):
        import requests
        requests.post(url, json=body, timeout=10)

    results = classify_batch(
        items,
        alert=alert,
        webhook=webhook,
        poster=poster if alert else None,
        today=args.as_of or None,
    )
    posted = sum(1 for row in results if (row.get("alert") or {}).get("posted"))
    print(
        f"classify-replies: n={len(results)} posted={posted} "
        f"alert={alert} record={record} dry_run={bool(args.dry_run or (not args.alert and not args.record))}"
    )
    for row in results:
        print(
            f"  {row.get('email') or '-'} {row['category']} action={row['action']} "
            f"source={row['source']} alert={row['alert']['reason']}"
        )
    if record:
        from master_db import connect
        conn = connect(args.db or None)
        try:
            persist_results(conn, results)
        finally:
            conn.close()
        print("recorded locally")
    elif args.dry_run or not args.alert:
        print("no slack post")
    return 0


if __name__ == "__main__":
    sys.exit(main())
