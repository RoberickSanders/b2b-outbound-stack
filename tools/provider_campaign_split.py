#!/usr/bin/env python3
"""Split a lead list into one DRAFTED campaign per recipient email provider.

MX lookup decides the bucket: Google Workspace, Microsoft 365, or other.
Unknown MX is not guessed. Those leads stay in the other draft and are tagged
mx_status=unknown. A domain with no MX records (explicit "none") is withheld,
not uploaded. Catch-all domains are withheld from the draft upload by default
because the address was never proven. The same email cannot land in two
campaigns. Unsubscribes and bounces are always left out.

Default run prints the plan. It does not create a Smartlead campaign and it
never sends START. --create-drafts is opt-in and still only creates drafts.
"""

import argparse
import csv
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from decision_makers import is_catch_all
from ops_config import exclusion_reason

BUCKETS = ("google_workspace", "microsoft_365", "other")
BUCKET_LABELS = {
    "google_workspace": "Google Workspace",
    "microsoft_365": "Microsoft 365",
    "other": "Other",
}
_GOOGLE = {"google", "google_workspace", "gmail", "googlemail"}
_MICROSOFT = {"microsoft", "microsoft_365", "office365", "outlook"}
_UNKNOWN = {"unknown", ""}
_NO_MX = {"none", "no_mx"}


def bucket_for_mx(label):
    """Return (bucket or None, mx_status).

    None means do not put this lead in a draft (no MX records).
    """
    label = (label or "").strip().lower()
    if label in _NO_MX:
        return None, "no_mx"
    if label in _UNKNOWN:
        return "other", "unknown"
    if label in _GOOGLE:
        return "google_workspace", "resolved"
    if label in _MICROSOFT:
        return "microsoft_365", "resolved"
    return "other", "resolved"


def domain_of(row):
    domain = (row.get("domain") or "").strip().lower()
    if domain:
        return domain
    email = (row.get("email") or "").strip().lower()
    if "@" in email:
        return email.rsplit("@", 1)[-1]
    return ""


def _prefer(current, new):
    """When the same email shows up twice, keep the safer copy."""
    if exclusion_reason(current) and not exclusion_reason(new):
        return new
    if is_catch_all(current) and not is_catch_all(new) and not exclusion_reason(new):
        return new
    return current


def _dedupe(rows, email_col):
    chosen = {}
    order = []
    duplicate_count = 0
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        email = (row.get(email_col) or row.get("email") or "").strip().lower()
        if not email or "@" not in email:
            continue
        copy = dict(row)
        copy["email"] = email
        if email in chosen:
            duplicate_count += 1
            chosen[email] = _prefer(chosen[email], copy)
            continue
        chosen[email] = copy
        order.append(email)
    return [chosen[email] for email in order], duplicate_count


def mx_label_for(row, lookup):
    existing = (row.get("mx_provider") or row.get("mx_type") or "").strip().lower()
    if existing:
        return existing
    domain = domain_of(row)
    if not domain or lookup is None:
        return "unknown"
    try:
        label = lookup(domain)
    except Exception:
        return "unknown"
    return (label or "unknown").strip().lower()


def build_plans(rows, *, client, target, as_of=None, lookup=None, email_col="email",
                include_catch_all=False):
    """Group leads into draft campaign plans. Does not call Smartlead."""
    as_of = as_of or datetime.now(timezone.utc)
    if isinstance(as_of, date):
        stamp = as_of.strftime("%d%b%Y")
    else:
        stamp = str(as_of)

    unique, duplicate_count = _dedupe(rows, email_col)
    grouped = {bucket: [] for bucket in BUCKETS}
    withheld = {"catch_all": [], "excluded": [], "no_mx": []}
    unknown_count = 0

    for row in unique:
        reason = exclusion_reason(row)
        if reason:
            row = dict(row)
            row["withheld_reason"] = reason
            withheld["excluded"].append(row)
            continue
        label = mx_label_for(row, lookup)
        bucket, mx_status = bucket_for_mx(label)
        tagged = dict(row)
        tagged["mx_provider"] = label or "unknown"
        tagged["mx_status"] = mx_status
        if bucket is None:
            tagged["withheld_reason"] = "no_mx"
            withheld["no_mx"].append(tagged)
            continue
        tagged["email_provider"] = bucket
        if mx_status == "unknown":
            unknown_count += 1
        if is_catch_all(tagged) and not include_catch_all:
            tagged["withheld_reason"] = "catch_all"
            tagged["catch_all"] = 1
            withheld["catch_all"].append(tagged)
            continue
        tagged["catch_all"] = 1 if is_catch_all(tagged) else 0
        grouped[bucket].append(tagged)

    plans = []
    for bucket in BUCKETS:
        leads = grouped[bucket]
        if not leads:
            continue
        plans.append({
            "name": f"{client} - {target} - {BUCKET_LABELS[bucket]} - {stamp}",
            "status": "DRAFTED",
            "provider": bucket,
            "leads": leads,
            "lead_count": len(leads),
            "unknown_mx": sum(1 for lead in leads if lead.get("mx_status") == "unknown"),
        })

    return {
        "status": "DRAFTED",
        "plans": plans,
        "duplicates": duplicate_count,
        "unknown_mx": unknown_count,
        "withheld_catch_all": withheld["catch_all"],
        "withheld_excluded": withheld["excluded"],
        "withheld_no_mx": withheld["no_mx"],
    }


def api_payload(plan):
    """Body for Smartlead campaign create. Name only. Never a start command."""
    if plan.get("status") != "DRAFTED":
        raise RuntimeError("refusing to create a campaign that is not DRAFTED")
    name = plan.get("name") or ""
    if not name:
        raise RuntimeError("draft campaign is missing a name")
    return {"name": name}


def create_drafts(plans, poster):
    """Call poster once per non-empty draft. poster sees name only."""
    created = []
    for plan in plans:
        if not plan.get("leads"):
            continue
        payload = api_payload(plan)
        created.append({"name": payload["name"], "response": poster(payload)})
    return created


def _summary(result):
    parts = []
    for plan in result["plans"]:
        parts.append(f"{plan['provider']}={plan['lead_count']}")
    return (
        f"provider-split: {', '.join(parts) or 'none'} "
        f"unknown_mx={result['unknown_mx']} "
        f"catch_all_withheld={len(result['withheld_catch_all'])} "
        f"excluded={len(result['withheld_excluded'])} "
        f"no_mx={len(result['withheld_no_mx'])} "
        f"duplicates={result['duplicates']}"
    )


def write_plan(result, out_dir):
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "status": "DRAFTED",
        "plans": [
            {key: value for key, value in plan.items() if key != "leads"}
            for plan in result["plans"]
        ],
        "unknown_mx": result["unknown_mx"],
        "duplicates": result["duplicates"],
        "withheld_catch_all": len(result["withheld_catch_all"]),
        "withheld_excluded": len(result["withheld_excluded"]),
        "withheld_no_mx": len(result["withheld_no_mx"]),
    }
    (out_dir / "draft_campaigns.json").write_text(json.dumps(manifest, indent=2))
    for plan in result["plans"]:
        _write_rows(out_dir / f"{plan['provider']}.csv", plan["leads"])
    if result["withheld_catch_all"]:
        _write_rows(out_dir / "withheld_catch_all.csv", result["withheld_catch_all"])
    if result["withheld_no_mx"]:
        _write_rows(out_dir / "withheld_no_mx.csv", result["withheld_no_mx"])
    return out_dir


def _write_rows(path, rows):
    fields = []
    for row in rows:
        for key in row:
            if key not in fields and not str(key).startswith("_"):
                fields.append(key)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields or ["email"], extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: v for k, v in row.items() if not str(k).startswith("_")})


def write_draft_plan(contacts, out_dir, client, target, lookup=None):
    """Used by forge export. No Smartlead calls. Unknown MX stays unknown."""
    result = build_plans(contacts, client=client, target=target, lookup=lookup)
    write_plan(result, out_dir)
    return result


def live_mx_lookup(domain, cache=None):
    """dig MX, then the same host patterns seg_aware_sort already uses."""
    cache = cache if cache is not None else {}
    domain = (domain or "").strip().lower()
    if not domain:
        return "unknown"
    if domain in cache:
        return cache[domain]
    try:
        from seg_aware_sort import _dig_mx, classify_mx_hosts
        hosts = _dig_mx(domain)
        label = classify_mx_hosts(hosts) if hosts else "unknown"
    except Exception:
        label = "unknown"
    cache[domain] = label
    return label


def _read_csv(path, email_col):
    with open(path, newline="", encoding="utf-8", errors="replace") as handle:
        reader = csv.DictReader(handle)
        rows = list(reader)
        if email_col not in (reader.fieldnames or []) and "email" not in (reader.fieldnames or []):
            raise SystemExit(f"no {email_col!r} column in {path}")
    return rows


def _poster_from_env():
    import os
    import requests
    key = os.environ.get("SMARTLEAD_API_KEY", "")
    if not key or key.startswith("your-"):
        raise SystemExit("SMARTLEAD_API_KEY is not set. No campaign was created.")

    def poster(payload):
        if payload.get("status") not in (None,) or "START" == str(payload.get("status", "")).upper():
            raise RuntimeError("refusing to send a campaign start")
        # Payload is name only. Smartlead creates the campaign as a draft.
        response = requests.post(
            "https://server.smartlead.ai/api/v1/campaigns/create",
            params={"api_key": key},
            json=payload,
            timeout=30,
        )
        return {"http_status": response.status_code, "body": response.text[:300]}

    return poster


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Split leads into DRAFT campaigns by recipient email provider."
    )
    parser.add_argument("--input", required=True)
    parser.add_argument("--client", default="ClientC")
    parser.add_argument("--target", default="Campaign")
    parser.add_argument("--out-dir", help="Write one CSV per provider plus draft_campaigns.json")
    parser.add_argument("--email-col", default="email")
    parser.add_argument("--include-catch-all", action="store_true",
                        help="Put catch-all addresses in the draft. Off by default.")
    parser.add_argument("--create-drafts", action="store_true",
                        help="Create DRAFTED Smartlead campaigns. Never starts them.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print the plan only. Ignores --out-dir and --create-drafts.")
    parser.add_argument("--mx-json", help="Optional domain to provider map. Skips live MX.")
    args = parser.parse_args(argv)

    rows = _read_csv(args.input, args.email_col)
    lookup = None
    if args.mx_json:
        mapping = {k.lower(): v for k, v in json.loads(Path(args.mx_json).read_text()).items()}
        lookup = lambda domain, mapping=mapping: mapping.get(domain, "unknown")
    elif any((row.get("mx_provider") or row.get("mx_type")) for row in rows):
        lookup = None
    else:
        cache = {}
        lookup = lambda domain, cache=cache: live_mx_lookup(domain, cache)

    result = build_plans(
        rows,
        client=args.client,
        target=args.target,
        lookup=lookup,
        email_col=args.email_col,
        include_catch_all=args.include_catch_all,
    )
    print(_summary(result))
    for plan in result["plans"]:
        print(f"  DRAFT {plan['name']} ({plan['lead_count']} leads)")

    if args.dry_run or (not args.out_dir and not args.create_drafts):
        print("dry-run: no files written, no campaign created")
        return 0
    if args.out_dir:
        write_plan(result, args.out_dir)
        print(f"wrote {args.out_dir}")
    if args.create_drafts:
        create_drafts(result["plans"], _poster_from_env())
        print("created DRAFT campaigns only")
    return 0


if __name__ == "__main__":
    sys.exit(main())
