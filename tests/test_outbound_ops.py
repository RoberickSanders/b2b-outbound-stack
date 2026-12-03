"""Outbound ops: decision makers, provider drafts, inbox flags, replies, call list, recontact."""

import csv
import json
import sqlite3
from datetime import date

import pytest

from ops_config import resolve_cap


def _person(email, title, company, domain, **extra):
    row = {
        "email": email,
        "first_name": extra.pop("first_name", "Dana"),
        "last_name": extra.pop("last_name", "Hale"),
        "title": title,
        "company": company,
        "domain": domain,
    }
    row.update(extra)
    return row


# --------------------------------------------------------------------------
# Decision makers
# --------------------------------------------------------------------------

def test_cap_keeps_highest_titles():
    from decision_makers import select_decision_makers
    people = [
        _person("intern@northwind.example", "Intern", "Northwind HVAC", "northwind.example", first_name="Ian"),
        _person("coord@northwind.example", "Coordinator", "Northwind HVAC", "northwind.example", first_name="Cora"),
        _person("office@northwind.example", "Office Manager", "Northwind HVAC", "northwind.example", first_name="Olive"),
        _person("gm@northwind.example", "General Manager", "Northwind HVAC", "northwind.example", first_name="Glen"),
        _person("vp@northwind.example", "VP of Sales", "Northwind HVAC", "northwind.example", first_name="Vera"),
        _person("coo@northwind.example", "COO", "Northwind HVAC", "northwind.example", first_name="Casey"),
        _person("ceo@northwind.example", "CEO", "Northwind HVAC", "northwind.example", first_name="Cleo"),
        _person("owner@northwind.example", "Owner", "Northwind HVAC", "northwind.example", first_name="Owen"),
    ]
    kept, report = select_decision_makers(people, cap=5)
    emails = {row["email"] for row in kept}
    assert emails == {
        "owner@northwind.example",
        "ceo@northwind.example",
        "coo@northwind.example",
        "vp@northwind.example",
        "gm@northwind.example",
    }
    assert report["cap"] == 5
    assert report["kept"] == 5


def test_smaller_cap_and_short_company():
    from decision_makers import select_decision_makers
    people = [
        _person("a@cedarline.example", "Owner", "Cedarline Property", "cedarline.example"),
        _person("b@cedarline.example", "CFO", "Cedarline Property", "cedarline.example", first_name="Mina"),
    ]
    kept, _report = select_decision_makers(people, cap=3)
    assert len(kept) == 2


def test_finance_segment_is_preferred_then_filled():
    from decision_makers import select_decision_makers
    people = [
        _person("owner@harbor.example", "Owner", "Harborlight Clinics", "harbor.example"),
        _person("cfo@harbor.example", "CFO", "Harborlight Clinics", "harbor.example", first_name="Cara"),
        _person("ctrl@harbor.example", "Controller", "Harborlight Clinics", "harbor.example", first_name="Cole"),
    ]
    kept, _report = select_decision_makers(people, cap=3, segment="finance")
    assert [row["email"] for row in kept[:2]] == ["cfo@harbor.example", "ctrl@harbor.example"]
    assert kept[2]["email"] == "owner@harbor.example"


def test_segment_only_does_not_backfill():
    from decision_makers import select_decision_makers
    people = [
        _person("owner@harbor.example", "Owner", "Harborlight Clinics", "harbor.example"),
        _person("cfo@harbor.example", "CFO", "Harborlight Clinics", "harbor.example", first_name="Cara"),
    ]
    kept, _report = select_decision_makers(people, cap=3, segment="finance", fill=False)
    assert [row["email"] for row in kept] == ["cfo@harbor.example"]


def test_unknown_segment_raises():
    from decision_makers import select_decision_makers
    with pytest.raises(ValueError):
        select_decision_makers([_person("a@x.example", "Owner", "X", "x.example")], segment="nope")


def test_vice_president_ranks_below_owner():
    from decision_makers import select_decision_makers, title_score
    assert title_score("Vice President of Operations")[0] < title_score("Owner")[0]
    kept, _report = select_decision_makers([
        _person("vp@lumen.example", "Vice President of Operations", "Lumen Freight", "lumen.example"),
        _person("own@lumen.example", "Owner", "Lumen Freight", "lumen.example", first_name="Nia"),
    ], cap=1)
    assert kept[0]["email"] == "own@lumen.example"


def test_assistant_to_the_owner_is_not_the_owner():
    from decision_makers import title_score
    assert title_score("Assistant to the Owner")[0] == 0
    assert title_score("Owner")[0] > 0


def test_catch_all_sorts_behind_a_real_mailbox():
    from decision_makers import select_decision_makers
    kept, _report = select_decision_makers([
        _person("catch@northwind.example", "Owner", "Northwind HVAC", "northwind.example", catch_all=True),
        _person("real@northwind.example", "Owner", "Northwind HVAC", "northwind.example", first_name="Rita"),
    ], cap=1)
    assert kept[0]["email"] == "real@northwind.example"
    assert kept[0]["catch_all"] == 0


def test_same_email_across_companies_kept_once():
    from decision_makers import select_decision_makers
    kept, report = select_decision_makers([
        _person("dana@shared.example", "Intern", "Northwind HVAC", "northwind.example"),
        _person("dana@shared.example", "Owner", "Cedarline Property", "cedarline.example", first_name="Dana"),
    ], cap=5)
    assert [row["email"] for row in kept] == ["dana@shared.example"]
    assert kept[0]["company"] == "Cedarline Property"
    assert report["duplicates"] == 1


def test_unsubscribes_and_bounces_are_excluded():
    from decision_makers import select_decision_makers
    kept, report = select_decision_makers([
        _person("gone@northwind.example", "Owner", "Northwind HVAC", "northwind.example", status="unsubscribed"),
        _person("bad@northwind.example", "CEO", "Northwind HVAC", "northwind.example", status="bounced"),
        _person("mv@northwind.example", "CFO", "Northwind HVAC", "northwind.example", mv_result="invalid"),
        _person("ok@northwind.example", "COO", "Northwind HVAC", "northwind.example"),
    ], cap=5)
    assert [row["email"] for row in kept] == ["ok@northwind.example"]
    assert report["excluded"] == 3


def test_cap_bounds():
    assert resolve_cap(3) == 3
    with pytest.raises(ValueError):
        resolve_cap(0)
    with pytest.raises(ValueError):
        resolve_cap(99)


def test_complement_titles_match_the_old_pairs():
    from decision_makers import complement_titles
    assert complement_titles("Owner") == ["director of operations", "general manager"]
    assert complement_titles("Reception") == ["director", "manager", "operations"]


def test_additional_contacts_fill_up_to_cap():
    from decision_makers import additional_contacts
    existing = [_person("own@northwind.example", "Owner", "Northwind HVAC", "northwind.example")]
    candidates = [
        _person("intern@northwind.example", "Intern", "Northwind HVAC", "northwind.example"),
        _person("cfo@northwind.example", "CFO", "Northwind HVAC", "northwind.example", first_name="Cara"),
        _person("gm@northwind.example", "General Manager", "Northwind HVAC", "northwind.example", first_name="Glen"),
    ]
    extra = additional_contacts(existing, candidates, cap=3)
    assert [row["email"] for row in extra] == ["cfo@northwind.example", "gm@northwind.example"]


def test_decision_maker_cli_dry_run_does_not_write(tmp_path):
    from decision_makers import main
    src = tmp_path / "in.csv"
    with src.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["email", "title", "company", "domain", "first_name", "last_name"])
        writer.writeheader()
        writer.writerow(_person("a@northwind.example", "Owner", "Northwind HVAC", "northwind.example"))
    out = tmp_path / "out.csv"
    assert main(["--input", str(src), "--output", str(out), "--dry-run"]) == 0
    assert not out.exists()


# --------------------------------------------------------------------------
# Provider split
# --------------------------------------------------------------------------

def _mx_lookup(domain):
    return {
        "northwind.example": "google",
        "cedarline.example": "microsoft",
        "harbor.example": "mimecast",
        "lumen.example": "none",
    }.get(domain, "unknown")


def _split_rows():
    return [
        _person("dana@northwind.example", "Owner", "Northwind HVAC", "northwind.example"),
        _person("dana@northwind.example", "Owner", "Northwind HVAC", "northwind.example"),
        _person("catch@northwind.example", "CFO", "Northwind HVAC", "northwind.example", catch_all="yes", first_name="Cara"),
        _person("gone@northwind.example", "COO", "Northwind HVAC", "northwind.example", status="unsubscribed"),
        _person("marcus@cedarline.example", "Owner", "Cedarline Property", "cedarline.example", first_name="Marcus"),
        _person("bad@cedarline.example", "CEO", "Cedarline Property", "cedarline.example", status="bounced"),
        _person("priya@harbor.example", "Owner", "Harborlight Clinics", "harbor.example", first_name="Priya"),
        _person("owen@lumen.example", "Owner", "Lumen Freight", "lumen.example", first_name="Owen"),
        _person("elena@brightpath.example", "Owner", "Brightpath Schools", "brightpath.example", first_name="Elena"),
    ]


def test_provider_buckets_and_edges():
    from provider_campaign_split import build_plans
    result = build_plans(
        _split_rows(),
        client="ClientC",
        target="HVAC",
        as_of=date(2026, 12, 3),
        lookup=_mx_lookup,
    )
    by_provider = {plan["provider"]: plan for plan in result["plans"]}
    assert set(by_provider) == {"google_workspace", "microsoft_365", "other"}
    assert all(plan["status"] == "DRAFTED" for plan in result["plans"])
    assert [row["email"] for row in by_provider["google_workspace"]["leads"]] == ["dana@northwind.example"]
    assert [row["email"] for row in by_provider["microsoft_365"]["leads"]] == ["marcus@cedarline.example"]
    other = [row["email"] for row in by_provider["other"]["leads"]]
    assert other == ["priya@harbor.example", "elena@brightpath.example"]
    elena = by_provider["other"]["leads"][1]
    assert elena["mx_status"] == "unknown"
    assert elena["email_provider"] == "other"
    assert result["unknown_mx"] == 1
    assert result["duplicates"] == 1
    assert {row["email"] for row in result["withheld_catch_all"]} == {"catch@northwind.example"}
    assert {row["email"] for row in result["withheld_no_mx"]} == {"owen@lumen.example"}
    excluded = {row["email"] for row in result["withheld_excluded"]}
    assert excluded == {"gone@northwind.example", "bad@cedarline.example"}
    assert "Google Workspace" in by_provider["google_workspace"]["name"]
    assert by_provider["google_workspace"]["name"].endswith("03Dec2026")


def test_create_drafts_never_sends_start():
    from provider_campaign_split import api_payload, build_plans, create_drafts
    result = build_plans(
        [_person("dana@northwind.example", "Owner", "Northwind HVAC", "northwind.example")],
        client="ClientC",
        target="HVAC",
        lookup=_mx_lookup,
    )
    seen = []

    def poster(payload):
        seen.append(payload)
        assert "status" not in payload
        assert "START" not in json.dumps(payload)
        return {"id": 1}

    create_drafts(result["plans"], poster)
    assert seen and seen[0]["name"]
    with pytest.raises(RuntimeError):
        api_payload({"name": "Nope", "status": "START"})


def test_provider_cli_dry_run_writes_nothing(tmp_path):
    from provider_campaign_split import main
    src = tmp_path / "leads.csv"
    with src.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["email", "domain", "mx_provider", "title", "company"])
        writer.writeheader()
        writer.writerow({
            "email": "dana@northwind.example",
            "domain": "northwind.example",
            "mx_provider": "google",
            "title": "Owner",
            "company": "Northwind HVAC",
        })
    out = tmp_path / "split"
    assert main([
        "--input", str(src),
        "--out-dir", str(out),
        "--create-drafts",
        "--dry-run",
    ]) == 0
    assert not out.exists()


# --------------------------------------------------------------------------
# Inbox rotation
# --------------------------------------------------------------------------

def _box(email, role, warmup, bounce=1.0):
    return {
        "email": email,
        "role": role,
        "warmup_pct": warmup,
        "bounce_rate_pct": bounce,
        "age_days": 40,
        "smtp_ok": True,
    }


def test_one_spare_per_sender_and_weakest_slice():
    from inbox_rotation import build_report, weakest_count
    boxes = [_box(f"s{i}@send.example", "sending", warmup=i * 10) for i in range(1, 11)]
    boxes += [_box(f"w{i}@warm.example", "warming", warmup=80) for i in range(1, 11)]
    report = build_report(boxes, fraction=0.2)
    assert report["sending_count"] == 10
    assert report["warming_count"] == 10
    assert report["shortfall"] == 0
    assert report["covered"] is True
    assert report["deletes"] == 0
    assert report["sends"] == 0
    assert len(report["flagged"]) == 2
    assert [row["email"] for row in report["flagged"]] == ["s1@send.example", "s2@send.example"]
    assert weakest_count(5, 0.2) == 1
    assert weakest_count(4, 0.2) == 1
    assert weakest_count(0, 0.2) == 0


def test_spare_shortfall_and_duplicate_inbox():
    from inbox_rotation import build_report
    report = build_report([
        _box("a@send.example", "sending", 90),
        _box("a@send.example", "sending", 10),
        _box("b@send.example", "sending", 80),
        _box("w@warm.example", "insurance", 70),
        _box("mystery@pool.example", "unassigned", 50),
    ], fraction=0.2)
    assert report["sending_count"] == 2
    assert report["warming_count"] == 1
    assert report["shortfall"] == 1
    assert report["unassigned"] == ["mystery@pool.example"]
    # Duplicate row kept the one with the same known fields. Health still flags the weaker sender.
    assert report["deletes"] == 0


def test_inbox_cli_dry_run(tmp_path):
    from inbox_rotation import main
    src = tmp_path / "boxes.json"
    src.write_text(json.dumps([
        _box("a@send.example", "sending", 20),
        _box("w@warm.example", "warming", 90),
    ]))
    out = tmp_path / "report.json"
    assert main(["--input", str(src), "--out", str(out), "--dry-run"]) == 0
    assert not out.exists()


def test_rotation_record_flags_without_delete(tmp_path):
    from inbox_rotation import build_report, record_report
    from master_db import connect
    report = build_report([
        _box("a@send.example", "sending", 10),
        _box("b@send.example", "sending", 90),
        _box("w@warm.example", "warming", 80),
    ], fraction=0.5)
    conn = connect(str(tmp_path / "leads.db"))
    record_report(conn, report, month="2026-12")
    rows = list(conn.execute("SELECT email, role, flagged FROM mailbox_pool ORDER BY email"))
    conn.close()
    flagged = {row["email"] for row in rows if row["flagged"]}
    assert "a@send.example" in flagged
    assert all(row["role"] in {"sending", "warming"} for row in rows)


# --------------------------------------------------------------------------
# Replies
# --------------------------------------------------------------------------

def test_llm_classification_and_heuristic_fallback():
    from reply_classify import classify_reply

    def complete(_system, _user):
        return '{"category": "positive", "summary": "Wants a time this week."}'

    found = classify_reply("maybe", complete=complete)
    assert found["category"] == "positive"
    assert found["source"] == "llm"

    def broken(_system, _user):
        raise RuntimeError("no key")

    fallback = classify_reply("please unsubscribe me", complete=broken)
    assert fallback["category"] == "unsubscribe"
    assert fallback["source"] == "heuristic"


def test_rule_categories_and_bounce():
    from reply_classify import classify_reply
    cases = {
        "I am out of the office until 2026-12-20": "out_of_office",
        "You have the wrong person": "wrong_person",
        "Not a good time, try next quarter": "not_now",
        "Yes let's book a call": "positive",
        "Too expensive for us": "objection",
        "Mailer-Daemon: delivery failed, user unknown": "bounce",
    }
    for text, category in cases.items():
        assert classify_reply(text, complete=lambda *_: "not json")["category"] == category


def test_positive_alert_is_opt_in_and_deduped():
    from reply_classify import classify_batch
    posts = []

    def poster(url, body):
        posts.append((url, body))

    items = [
        {"email": "dana@northwind.example", "text": "not interested", "received_at": "2026-12-01",
         "first_name": "Dana", "company": "Northwind HVAC"},
        {"email": "dana@northwind.example", "text": "yes let's book a call", "received_at": "2026-12-03",
         "first_name": "Dana", "company": "Northwind HVAC"},
        {"email": "gone@northwind.example", "text": "yes let's book a call", "received_at": "2026-12-03",
         "status": "unsubscribed", "first_name": "Glen", "company": "Northwind HVAC"},
    ]
    quiet = classify_batch(items, alert=False, webhook="https://hooks.example/abc", poster=poster)
    assert posts == []
    assert quiet[0]["category"] == "positive"
    assert quiet[0]["alert"]["reason"] == "alerts_disabled"
    assert quiet[1]["action"] == "exclude"

    classify_batch(items, alert=True, webhook="https://hooks.example/abc", poster=poster)
    assert len(posts) == 1
    assert "Dana" in posts[0][1]["text"]
    assert "Northwind HVAC" in posts[0][1]["text"]


def test_ooo_requeue_persists_without_reopening_unsub(tmp_path):
    from master_db import connect
    from reply_classify import classify_batch, persist_results
    conn = connect(str(tmp_path / "leads.db"))
    conn.execute(
        """INSERT INTO leads (email, first_name, company, source, status, sent_date, date_added)
           VALUES ('ooo@northwind.example', 'Owen', 'Northwind HVAC', 'test', 'sent', '2026-11-01', '2026-11-01')"""
    )
    conn.execute(
        """INSERT INTO leads (email, first_name, company, source, status, sent_date, date_added)
           VALUES ('gone@northwind.example', 'Glen', 'Northwind HVAC', 'test', 'unsubscribed', '2026-10-01', '2026-10-01')"""
    )
    conn.commit()
    results = classify_batch(
        [
            {"email": "ooo@northwind.example", "text": "I am out of the office until 2026-12-20",
             "first_name": "Owen", "company": "Northwind HVAC"},
            {"email": "gone@northwind.example", "text": "I am out of the office until 2026-12-20",
             "status": "unsubscribed", "first_name": "Glen", "company": "Northwind HVAC"},
            {"email": "bad@northwind.example", "text": "Mailer-Daemon: undeliverable, user unknown"},
        ],
        alert=True,
        webhook="https://hooks.example/abc",
        poster=lambda *_: (_ for _ in ()).throw(AssertionError("should not post")),
        today="2026-12-03",
    )
    by_email = {row["email"]: row for row in results}
    assert by_email["ooo@northwind.example"]["action"] == "requeue"
    assert by_email["ooo@northwind.example"]["requeue_on"] == "2026-12-20"
    assert by_email["gone@northwind.example"]["action"] == "exclude"
    assert by_email["bad@northwind.example"]["action"] == "suppress_bounce"
    persist_results(conn, results)
    ooo = conn.execute("SELECT status, sent_date, requeue_on FROM leads WHERE email='ooo@northwind.example'").fetchone()
    gone = conn.execute("SELECT status, sent_date FROM leads WHERE email='gone@northwind.example'").fetchone()
    assert ooo["status"] == "queued"
    assert ooo["sent_date"] == "2026-11-01"
    assert ooo["requeue_on"] == "2026-12-20"
    assert gone["status"] == "unsubscribed"
    assert gone["sent_date"] == "2026-10-01"
    conn.close()


def test_no_key_unsubscribe_uses_router_fallback(monkeypatch):
    monkeypatch.delenv("KIMI_API_KEY", raising=False)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "")
    monkeypatch.delenv("FORGE_FORCE_CLAUDE", raising=False)
    from reply_classify import classify_reply
    found = classify_reply("please remove me from this list")
    assert found["category"] == "unsubscribe"
    assert found["source"] == "heuristic"


# --------------------------------------------------------------------------
# Call list
# --------------------------------------------------------------------------

def test_call_list_orders_dedupes_and_excludes(tmp_path):
    from call_list import build_call_list, main
    built = build_call_list(
        [
            {"email": "dana@northwind.example", "first_name": "Dana", "last_name": "Hale",
             "company": "Northwind HVAC", "title": "Owner", "category": "positive"},
            {"email": "gone@northwind.example", "category": "positive", "status": "unsubscribed"},
            {"email": "bad@cedarline.example", "category": "objection"},
        ],
        [
            {"email": "dana@northwind.example", "first_name": "Dana", "company": "Northwind HVAC"},
            {"email": "marcus@cedarline.example", "first_name": "Marcus", "company": "Cedarline Property",
             "catch_all": "1", "mv_result": "catch_all"},
            {"email": "bad@harbor.example", "status": "bounced", "company": "Harborlight Clinics"},
        ],
        as_of="2026-12-03",
        days=2,
    )
    assert built["booking_target"] == "2026-12-05"
    assert [row["email"] for row in built["rows"]] == [
        "dana@northwind.example",
        "marcus@cedarline.example",
    ]
    assert built["rows"][0]["list_source"] == "positive_reply"
    assert built["rows"][1]["list_source"] == "emailed"
    assert built["rows"][1]["catch_all"] == 1
    assert built["rows"][0]["booking_target"] == "2026-12-05"
    assert built["skipped"]["excluded"] == 2
    assert built["skipped"]["not_positive"] == 1

    src = tmp_path / "replies.csv"
    with src.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["email", "category", "first_name", "company"])
        writer.writeheader()
        writer.writerow({
            "email": "dana@northwind.example",
            "category": "positive",
            "first_name": "Dana",
            "company": "Northwind HVAC",
        })
    out = tmp_path / "calls.csv"
    assert main(["--replies", str(src), "--out", str(out), "--as-of", "2026-12-03", "--dry-run"]) == 0
    assert not out.exists()


# --------------------------------------------------------------------------
# Recontact
# --------------------------------------------------------------------------

def _lead(email, status, sent, **extra):
    row = {
        "email": email,
        "status": status,
        "sent_date": sent,
        "company": "Northwind HVAC",
    }
    row.update(extra)
    return row


def test_recontact_window_edges_and_exclusions():
    from recontact_cycle import select_recontact
    leads = [
        _lead("quiet@northwind.example", "sent", "2026-10-19"),  # 45 days before 2026-12-03
        _lead("edge30@northwind.example", "sent", "2026-11-03"),  # 30 days
        _lead("edge60@northwind.example", "sent", "2026-10-04"),  # 60 days
        _lead("soon@northwind.example", "sent", "2026-11-04"),  # 29 days
        _lead("old@northwind.example", "sent", "2026-10-03"),  # 61 days
        _lead("replied@northwind.example", "replied", "2026-10-19"),
        _lead("gone@northwind.example", "unsubscribed", "2026-10-19"),
        _lead("bad@northwind.example", "bounced", "2026-10-19"),
        _lead("ooo-due@northwind.example", "sent", "2026-12-01",
              reply_category="out_of_office", requeue_on="2026-12-03"),
        _lead("ooo-wait@northwind.example", "sent", "2026-12-01",
              reply_category="out_of_office", requeue_on="2026-12-20"),
        _lead("quiet@northwind.example", "sent", "2026-10-19"),
    ]
    result = select_recontact(leads, today="2026-12-03", min_days=30, max_days=60)
    emails = [row["email"] for row in result["leads"]]
    assert emails == [
        "quiet@northwind.example",
        "edge30@northwind.example",
        "edge60@northwind.example",
        "ooo-due@northwind.example",
    ]
    reasons = {row["email"]: row["queue_reason"] for row in result["leads"]}
    assert reasons["ooo-due@northwind.example"] == "ooo_requeue"
    assert reasons["quiet@northwind.example"] == "quiet_window"
    assert result["skipped"]["excluded"] == 2
    assert result["skipped"]["duplicate"] == 1
    with pytest.raises(ValueError):
        select_recontact(leads, today="2026-12-03", min_days=60, max_days=30)


def test_recontact_apply_preserves_sent_date(tmp_path):
    from master_db import connect
    from recontact_cycle import apply_recontact, main, select_recontact
    conn = connect(str(tmp_path / "leads.db"))
    conn.execute(
        """INSERT INTO leads (email, company, source, status, sent_date, date_added)
           VALUES ('quiet@northwind.example', 'Northwind HVAC', 'test', 'sent', '2026-10-19', '2026-10-19')"""
    )
    conn.commit()
    picked = select_recontact(
        [dict(row) for row in conn.execute("SELECT * FROM leads")],
        today="2026-12-03",
        min_days=30,
        max_days=60,
    )
    # Dry path does not write.
    assert conn.execute("SELECT status FROM leads").fetchone()["status"] == "sent"
    written = apply_recontact(conn, picked["leads"])
    row = conn.execute("SELECT status, sent_date, notes FROM leads").fetchone()
    assert written["queued"] == 1
    assert row["status"] == "queued"
    assert row["sent_date"] == "2026-10-19"
    assert "fresh_angle" in (row["notes"] or "")
    conn.close()

    src = tmp_path / "leads.csv"
    with src.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["email", "status", "sent_date"])
        writer.writeheader()
        writer.writerow({"email": "quiet@northwind.example", "status": "sent", "sent_date": "2026-10-19"})
    assert main([
        "--input", str(src),
        "--as-of", "2026-12-03",
        "--apply",
        "--dry-run",
    ]) == 0


def test_schema_migration_adds_ops_columns(tmp_path):
    from master_db import LEAD_EXTRA_COLUMNS, SCHEMA, ensure_schema
    path = tmp_path / "old.db"
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    conn.execute(
        "INSERT INTO leads (email, status, sent_date, source) VALUES ('a@northwind.example', 'sent', '2026-10-01', 'test')"
    )
    conn.commit()
    ensure_schema(conn)
    cols = {row[1] for row in conn.execute("PRAGMA table_info(leads)")}
    for name, _decl in LEAD_EXTRA_COLUMNS:
        assert name in cols
    assert conn.execute("SELECT sent_date FROM leads").fetchone()[0] == "2026-10-01"
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"replies", "mailbox_pool", "draft_campaigns"} <= tables
    conn.close()


def test_new_files_have_no_banned_words_or_em_dashes():
    import pathlib
    import re
    root = pathlib.Path(__file__).resolve().parents[1]
    banned = re.compile(r"\b(REA|Hermes|Jev|Nous|Trellus|Lucius|Improvado|SDR)\b")
    files = [
        "ops_config.py",
        "tools/decision_makers.py",
        "tools/provider_campaign_split.py",
        "tools/inbox_rotation.py",
        "tools/reply_classify.py",
        "tools/call_list.py",
        "tools/recontact_cycle.py",
        "docs/diagram.mmd",
    ]
    for rel in files:
        text = (root / rel).read_text()
        assert banned.search(text) is None, rel
        assert "\u2014" not in text and "\u2013" not in text, rel
