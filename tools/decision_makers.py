#!/usr/bin/env python3
"""Pick several decision makers at one company.

Forge and enrich_second_contact.py used to stop at one extra person. This
module ranks everyone already found at a company by title (and by an optional
segment) and keeps a configurable cap, default 5. The working range is 3 to 5.

Catch-all addresses stay eligible but sort behind a verified mailbox with the
same title, because a catch-all check does not prove the person owns that
address. Unsubscribes and bounces are dropped. The same email at two companies
is kept once, on the higher-ranked row.

No network calls. Writes a CSV only when you pass --output and omit --dry-run.
"""

import argparse
import csv
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from export import score_contact
from ops_config import SEGMENTS, dm_cap, exclusion_reason, resolve_cap, truthy

# Longer phrases first. "vice president" must not inherit the president score.
_VP_RE = re.compile(r"\b(vice president|vp)\b", re.I)
_ASSISTANT_RE = re.compile(
    r"\b(assistant|intern|coordinator|receptionist|student)\b", re.I
)
_FINANCE_RE = re.compile(r"\b(cfo|chief financial|controller)\b", re.I)

_SEGMENT_RE = {
    "owner": re.compile(
        r"\b(owner|founder|co-founder|ceo|(?<!vice )president|managing partner)\b",
        re.I,
    ),
    "operations": re.compile(
        r"\b(coo|chief operating|operations|general manager|plant manager)\b", re.I
    ),
    "finance": re.compile(r"\b(cfo|chief financial|controller|finance|accounting)\b", re.I),
}

# Shared with enrich_second_contact so the two tools search for the same roles.
ROLE_COMPLEMENTS = {
    "owner": ["director of operations", "general manager", "office manager", "VP"],
    "president": ["director of operations", "VP of sales", "general manager"],
    "ceo": ["COO", "VP of operations", "director", "general manager"],
    "founder": ["director", "operations manager", "general manager"],
    "director": ["owner", "president", "manager"],
    "vp": ["director", "manager", "owner"],
}


def complement_titles(existing_title, limit=2):
    """Roles to look for when a company already has this title on file."""
    title = (existing_title or "").lower()
    for key, roles in ROLE_COMPLEMENTS.items():
        if key in title:
            return list(roles[:limit])
    return ["director", "manager", "operations"]


def title_score(title):
    """(score, priority). Higher is a better person to keep.

    Uses export.score_contact, then corrects two gaps in that scorer:
    vice president contains the word president, and finance titles are absent.
    """
    text = title or ""
    if _ASSISTANT_RE.search(text):
        return 0, "low"
    score, priority = score_contact(text)
    if _VP_RE.search(text) and priority == "owner":
        score, priority = 3, "buyer"
    if _FINANCE_RE.search(text) and score < 4:
        score, priority = 4, "executive"
    return score, priority


def segment_match(title, segment):
    if not segment:
        return False
    key = segment.strip().lower()
    if key not in _SEGMENT_RE:
        known = ", ".join(SEGMENTS)
        raise ValueError(f"unknown segment {segment!r}. Known: {known}")
    return bool(_SEGMENT_RE[key].search(title or ""))


def is_catch_all(contact):
    if truthy(contact.get("catch_all")):
        return True
    mv = str(contact.get("mv_result") or "").lower().replace("-", "_")
    return mv in {"catch_all", "catchall"}


def company_key(contact):
    domain = (contact.get("domain") or "").strip().lower()
    if domain:
        return domain
    email = (contact.get("email") or "").strip().lower()
    if "@" in email:
        return email.rsplit("@", 1)[-1]
    return (contact.get("company") or "").strip().lower() or "(unknown)"


def _person_key(contact):
    email = (contact.get("email") or "").strip().lower()
    if email:
        return ("email", email)
    name = f"{contact.get('first_name', '')} {contact.get('last_name', '')}".strip().lower()
    title = (contact.get("title") or "").strip().lower()
    company = company_key(contact)
    return ("person", company, name, title)


def select_decision_makers(contacts, cap=None, segment=None, fill=True):
    """Return (kept, report).

    kept is ranked per company, at most `cap` people, then deduped by email
    across companies. report counts exclusions, catch-all rows, and duplicates.
    """
    cap = resolve_cap(dm_cap() if cap is None else cap)
    groups = {}
    order = []
    excluded = []
    for index, contact in enumerate(contacts or []):
        if not isinstance(contact, dict):
            continue
        reason = exclusion_reason(contact)
        if reason:
            excluded.append({"email": contact.get("email", ""), "reason": reason})
            continue
        row = dict(contact)
        row["_i"] = index
        row["_score"] = title_score(row.get("title") or "")[0]
        row["_catch_all"] = is_catch_all(row)
        row["_segment_hit"] = segment_match(row.get("title") or "", segment) if segment else False
        key = company_key(row)
        if key not in groups:
            groups[key] = []
            order.append(key)
        groups[key].append(row)

    picked = []
    for key in order:
        picked.extend(_pick_company(groups[key], cap, segment, fill))

    kept = []
    duplicates = []
    seen = {}
    for row in picked:
        ident = _person_key(row)
        # Only emails collide across companies. Nameless rows stay with their company.
        if ident[0] != "email":
            kept.append(row)
            continue
        previous = seen.get(ident)
        if previous is None:
            seen[ident] = row
            kept.append(row)
            continue
        # Keep the higher title. Tie goes to whichever company we saw first.
        if row["_score"] > previous["_score"]:
            if previous in kept:
                kept.remove(previous)
            duplicates.append(_public(previous, note="duplicate_email"))
            seen[ident] = row
            kept.append(row)
        else:
            duplicates.append(_public(row, note="duplicate_email"))

    public = []
    for rank_reset in _renumber(kept):
        public.append(_public(rank_reset))

    report = {
        "cap": cap,
        "segment": segment or "",
        "companies": len(order),
        "kept": len(public),
        "excluded": len(excluded),
        "duplicates": len(duplicates),
        "catch_all": sum(1 for row in public if row.get("catch_all")),
        "excluded_rows": excluded,
        "duplicate_rows": duplicates,
    }
    return public, report


def _pick_company(people, cap, segment, fill):
    seen = set()
    uniq = []
    for person in people:
        ident = _person_key(person)
        if ident in seen:
            continue
        seen.add(ident)
        uniq.append(person)

    def sort_key(person):
        # Segment hits first when a segment is requested. Catch-all after a
        # real mailbox of the same rank. Higher title score first. Stable.
        segment_key = 0 if person["_segment_hit"] else 1
        catch_key = 1 if person["_catch_all"] else 0
        return (segment_key, catch_key, -person["_score"], person["_i"])

    if segment and not fill:
        uniq = [person for person in uniq if person["_segment_hit"]]
    uniq.sort(key=sort_key)
    chosen = uniq[:cap]
    for rank, person in enumerate(chosen, start=1):
        person["dm_rank"] = rank
        person["segment"] = _label_segment(person)
    return chosen


def _label_segment(person):
    title = person.get("title") or ""
    for name in SEGMENTS:
        if segment_match(title, name):
            return name
    return "general"


def _renumber(rows):
    """Ranks are per company. Recompute after cross-company email dedupe."""
    by_company = {}
    order = []
    for row in rows:
        key = company_key(row)
        if key not in by_company:
            by_company[key] = []
            order.append(key)
        by_company[key].append(row)
    out = []
    for key in order:
        group = by_company[key]
        group.sort(key=lambda person: person.get("dm_rank") or 99)
        for rank, person in enumerate(group, start=1):
            person["dm_rank"] = rank
            out.append(person)
    return out


def _public(row, note=""):
    clean = {k: v for k, v in row.items() if not k.startswith("_")}
    clean["catch_all"] = 1 if row.get("_catch_all") else 0
    clean["segment"] = row.get("segment") or _label_segment(row)
    if note:
        clean["note"] = note
    return clean


def additional_contacts(existing, candidates, cap=None, segment=None):
    """People in `candidates` worth adding so the company lands at `cap` total."""
    cap = resolve_cap(dm_cap() if cap is None else cap)
    existing = list(existing or [])
    slots = cap - len(existing)
    if slots <= 0:
        return []
    eligible = []
    for candidate in candidates or []:
        if title_score(candidate.get("title") or "")[0] <= 0:
            continue
        if exclusion_reason(candidate):
            continue
        eligible.append(candidate)
    chosen, _report = select_decision_makers(eligible, cap=max(slots, 1), segment=segment)
    have = {_person_key(person) for person in existing}
    extra = []
    for person in chosen:
        if _person_key(person) in have:
            continue
        extra.append(person)
        if len(extra) >= slots:
            break
    return extra


def _read_csv(path):
    with open(path, newline="", encoding="utf-8", errors="replace") as handle:
        return list(csv.DictReader(handle))


def _write_csv(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = []
    for row in rows:
        for key in row:
            if key not in fields:
                fields.append(key)
    if not fields:
        fields = ["email", "first_name", "last_name", "title", "company", "domain", "dm_rank", "segment"]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Keep 3 to 5 decision makers per company. Local CSV only."
    )
    parser.add_argument("--input", required=True, help="CSV of contacts")
    parser.add_argument("--output", help="Where to write the kept contacts")
    parser.add_argument("--cap", type=int, default=None, help="Per company. Default FORGE_DM_CAP or 5.")
    parser.add_argument("--segment", default="", help="owner, operations, or finance")
    parser.add_argument("--segment-only", action="store_true",
                        help="Do not fill remaining slots from outside the segment")
    parser.add_argument("--dry-run", action="store_true", help="Print counts and do not write")
    args = parser.parse_args(argv)

    contacts = _read_csv(args.input)
    kept, report = select_decision_makers(
        contacts,
        cap=args.cap,
        segment=args.segment or None,
        fill=not args.segment_only,
    )
    print(
        f"decision-makers: in={len(contacts)} kept={report['kept']} "
        f"cap={report['cap']} companies={report['companies']} "
        f"excluded={report['excluded']} duplicates={report['duplicates']} "
        f"catch_all={report['catch_all']} dry_run={bool(args.dry_run or not args.output)}"
    )
    if args.dry_run or not args.output:
        return 0
    _write_csv(args.output, kept)
    print(f"wrote {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
