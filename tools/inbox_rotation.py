#!/usr/bin/env python3
"""Inbox rotation report.

One warming spare for every sending inbox, and a monthly flag on the weakest
20 percent of sending inboxes. This flags and prints. It does not delete an
inbox, detach one, or send mail.

Roles: sending (in a campaign) and warming (spare, also called insurance).
Anything else is unassigned and is not treated as a sender.

Health uses warmup, bounce rate, age, reply rate, SMTP, and a blocked warmup.
Missing numbers stay neutral instead of looking perfect.
"""

import argparse
import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ops_config import weak_fraction

SENDING = "sending"
WARMING = "warming"


def _num(value):
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    try:
        return float(str(value).strip().rstrip("%"))
    except (TypeError, ValueError):
        return None


def normalize_role(box):
    role = str(box.get("role") or box.get("pool") or "").strip().lower()
    if role in {"sending", "active", "sender"}:
        return SENDING
    if role in {"warming", "warmup", "spare", "insurance"}:
        return WARMING
    return "unassigned"


def health_score(box):
    """Higher is healthier. None metrics do not pretend to be zero bounce."""
    warmup = _num(box.get("warmup_pct"))
    if warmup is None:
        details = box.get("warmup_details") or {}
        warmup = _num(details.get("warmup_reputation"))
    bounce = _num(box.get("bounce_rate_pct"))
    age = _num(box.get("age_days"))
    reply = _num(box.get("reply_rate_pct"))

    score = 50.0 if warmup is None else warmup
    if bounce is not None:
        score -= bounce * 8
    if age is not None:
        score += min(age, 90) / 10.0
    if reply is not None:
        score += reply * 5
    smtp = box.get("smtp_ok", box.get("is_smtp_success"))
    if smtp is False:
        score -= 25
    details = box.get("warmup_details") or {}
    if box.get("is_warmup_blocked") or details.get("is_warmup_blocked"):
        score -= 40
    return round(score, 2)


def weakest_count(n, fraction=None):
    """How many sending inboxes fall in the bottom slice.

    floor(n * fraction), but a pool of at least one still names its weakest
    inbox so a 4-inbox review does not flag nobody.
    """
    if fraction is None:
        fraction = weak_fraction()
    if n <= 0 or fraction <= 0:
        return 0
    count = int(math.floor(n * fraction + 1e-9))
    if count == 0:
        count = 1
    return min(count, n)


def _dedupe_boxes(mailboxes):
    """Same inbox email twice: keep the row that knows more about itself."""
    chosen = {}
    order = []
    for box in mailboxes or []:
        if not isinstance(box, dict):
            continue
        email = (box.get("email") or box.get("from_email") or "").strip().lower()
        if not email:
            continue
        copy = dict(box)
        copy["email"] = email
        copy["role"] = normalize_role(copy)
        if email not in chosen:
            chosen[email] = copy
            order.append(email)
            continue
        old = chosen[email]
        old_known = sum(1 for key in ("warmup_pct", "bounce_rate_pct", "age_days") if old.get(key) not in (None, ""))
        new_known = sum(1 for key in ("warmup_pct", "bounce_rate_pct", "age_days") if copy.get(key) not in (None, ""))
        if new_known > old_known:
            chosen[email] = copy
    return [chosen[email] for email in order]


def pair_spares(mailboxes):
    """One warming inbox per sending inbox. Extra spares stay unused."""
    boxes = _dedupe_boxes(mailboxes)
    sending = sorted((b for b in boxes if b["role"] == SENDING), key=lambda b: b["email"])
    warming = sorted((b for b in boxes if b["role"] == WARMING), key=lambda b: b["email"])
    unassigned = [b["email"] for b in boxes if b["role"] == "unassigned"]
    pairs = []
    for index, sender in enumerate(sending):
        spare = warming[index]["email"] if index < len(warming) else None
        pairs.append({"sending": sender["email"], "spare": spare})
    shortfall = max(0, len(sending) - len(warming))
    return {
        "sending_count": len(sending),
        "warming_count": len(warming),
        "required_spares": len(sending),
        "shortfall": shortfall,
        "covered": shortfall == 0,
        "pairs": pairs,
        "unused_spares": [b["email"] for b in warming[len(sending):]],
        "unassigned": unassigned,
        "sending": sending,
    }


def flag_weakest(sending, fraction=None):
    fraction = weak_fraction() if fraction is None else fraction
    ranked = sorted(sending, key=lambda box: (health_score(box), box.get("email") or ""))
    count = weakest_count(len(ranked), fraction)
    flagged = []
    for box in ranked[:count]:
        flagged.append({
            "email": box.get("email"),
            "health_score": health_score(box),
            "reason": "bottom_slice",
            "warmup_pct": box.get("warmup_pct"),
            "bounce_rate_pct": box.get("bounce_rate_pct"),
            "age_days": box.get("age_days"),
        })
    return flagged


def build_report(mailboxes, fraction=None):
    fraction = weak_fraction() if fraction is None else fraction
    spares = pair_spares(mailboxes)
    flagged = flag_weakest(spares["sending"], fraction)
    spare_for = {pair["sending"]: pair["spare"] for pair in spares["pairs"]}
    for row in flagged:
        row["suggested_spare"] = spare_for.get(row["email"])
    report = {
        "mode": "flag_and_report",
        "deletes": 0,
        "sends": 0,
        "fraction": fraction,
        "sending_count": spares["sending_count"],
        "warming_count": spares["warming_count"],
        "required_spares": spares["required_spares"],
        "shortfall": spares["shortfall"],
        "covered": spares["covered"],
        "pairs": spares["pairs"],
        "unused_spares": spares["unused_spares"],
        "unassigned": spares["unassigned"],
        "flagged": flagged,
    }
    if report["deletes"] or report["sends"]:
        raise RuntimeError("inbox rotation is report only")
    return report


def from_smartlead_account(acct, assigned_ids=None):
    """Map one Smartlead mailbox into the report shape. No network."""
    try:
        from mailbox_helpers import _age_days, _warmup_pct
        age = _age_days(acct)
        warmup = _warmup_pct(acct)
    except Exception:
        age = None
        warmup = None
    mailbox_id = acct.get("id")
    if assigned_ids is None:
        role = "unassigned"
    elif mailbox_id in assigned_ids:
        role = SENDING
    else:
        role = WARMING
    details = acct.get("warmup_details") or {}
    return {
        "email": acct.get("from_email") or acct.get("email") or "",
        "role": role,
        "warmup_pct": warmup,
        "age_days": age,
        "smtp_ok": acct.get("is_smtp_success"),
        "is_warmup_blocked": bool(details.get("is_warmup_blocked") or details.get("blocked")),
        "id": mailbox_id,
    }


def report_from_accounts(accounts, assigned_ids=None, fraction=None):
    boxes = [from_smartlead_account(acct, assigned_ids) for acct in accounts or []]
    return build_report(boxes, fraction=fraction)


def record_report(conn, report, month=None):
    """Write flag rows. Does not delete mailboxes or send."""
    from master_db import ensure_schema
    ensure_schema(conn)
    month = month or datetime.now(timezone.utc).strftime("%Y-%m")
    now = datetime.now(timezone.utc).isoformat()
    flagged = {row["email"] for row in report.get("flagged") or []}
    scores = {}
    for box in report.get("flagged") or []:
        scores[box["email"]] = box.get("health_score")
    for pair in report.get("pairs") or []:
        sender = pair.get("sending")
        if not sender:
            continue
        conn.execute(
            """INSERT INTO mailbox_pool (email, role, health_score, flagged, spare_for, report_month, updated_at)
               VALUES (?, 'sending', ?, ?, ?, ?, ?)
               ON CONFLICT(email) DO UPDATE SET
                 role='sending', health_score=excluded.health_score, flagged=excluded.flagged,
                 spare_for=excluded.spare_for, report_month=excluded.report_month, updated_at=excluded.updated_at""",
            (sender, scores.get(sender), 1 if sender in flagged else 0, pair.get("spare"), month, now),
        )
        spare = pair.get("spare")
        if spare:
            conn.execute(
                """INSERT INTO mailbox_pool (email, role, health_score, flagged, spare_for, report_month, updated_at)
                   VALUES (?, 'warming', NULL, 0, NULL, ?, ?)
                   ON CONFLICT(email) DO UPDATE SET
                     role='warming', flagged=0, report_month=excluded.report_month, updated_at=excluded.updated_at""",
                (spare, month, now),
            )
    conn.commit()
    return {"recorded": True, "deletes": 0, "sends": 0}


def _load_input(path):
    path = Path(path)
    text = path.read_text()
    if path.suffix.lower() == ".csv":
        import csv
        rows = list(csv.DictReader(text.splitlines()))
        for row in rows:
            for key in ("warmup_pct", "bounce_rate_pct", "age_days", "reply_rate_pct"):
                if row.get(key) == "":
                    row[key] = None
            if str(row.get("smtp_ok", "")).lower() in {"false", "0", "no"}:
                row["smtp_ok"] = False
            elif str(row.get("smtp_ok", "")).lower() in {"true", "1", "yes"}:
                row["smtp_ok"] = True
        return rows
    data = json.loads(text)
    if isinstance(data, dict) and "mailboxes" in data:
        return data["mailboxes"]
    return data


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Flag the weakest sending inboxes and check spare coverage. Report only."
    )
    parser.add_argument("--input", required=True, help="JSON or CSV of mailboxes")
    parser.add_argument("--fraction", type=float, default=None, help="Default 0.20")
    parser.add_argument("--out", help="Write the JSON report here")
    parser.add_argument("--record", action="store_true",
                        help="Save flags on the local mailbox_pool table. Still no deletes.")
    parser.add_argument("--db", help="SQLite path for --record. Default is the master DB.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print only. Ignores --out and --record.")
    args = parser.parse_args(argv)

    report = build_report(_load_input(args.input), fraction=args.fraction)
    print(
        f"inbox-rotation: sending={report['sending_count']} warming={report['warming_count']} "
        f"shortfall={report['shortfall']} flagged={len(report['flagged'])} "
        f"deletes={report['deletes']} sends={report['sends']}"
    )
    for row in report["flagged"]:
        spare = row.get("suggested_spare") or "none"
        print(f"  FLAG {row['email']} score={row['health_score']} spare={spare}")
    if report["shortfall"]:
        print(f"  short {report['shortfall']} warming spare(s). One spare per sending inbox.")

    if args.dry_run or (not args.out and not args.record):
        print("dry-run: nothing written")
        return 0
    if args.out:
        Path(args.out).write_text(json.dumps(report, indent=2))
        print(f"wrote {args.out}")
    if args.record:
        from master_db import connect
        conn = connect(args.db) if args.db else connect()
        record_report(conn, report)
        conn.close()
        print("recorded flags locally")
    return 0


if __name__ == "__main__":
    sys.exit(main())
