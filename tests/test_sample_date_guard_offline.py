"""Offline test: impossible sample dates are held, never published. No network, no database server.

Staging 2026-12-03: a Board of Health report named PFAS_Sampling_30360714 (the
report says Sampled 7/14/2026) was published as Jul 14, 3036 and showed under
"Last 30 days". Now:
  1. sample_date_problem() names a future or implausibly old date
  2. the Board of Health crawler holds such a report for hand entry (no result),
     and also one with no date in the file name or the report (PRD 4.2)
  3. the MassDEP crawler stores no such sample and lists it in the run's errors
  4. admin hand entry refuses the same dates
Run: python3 tests/test_sample_date_guard_offline.py
"""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DATABASE_URL", "postgresql://offline:offline@localhost:1/offline")

from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

from app import held_reports  # noqa: E402
from app.config import EARLIEST_PLAUSIBLE_SAMPLE_DATE, sample_date_problem  # noqa: E402
from app.database import Base  # noqa: E402
from app.models.results import PfasResult, SourceDiscoveryResult  # noqa: E402
from app.models.scraper import SeenDocument  # noqa: E402
from app.routers import admin  # noqa: E402
from app.scrapers import laserfiche as lf  # noqa: E402
from app.scrapers import massdep as md  # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}: {name}" + ("" if ok else f"  {detail}"))
    if not ok:
        failures.append(name)


# 1. The rule
today = date(2026, 12, 3)
check("a date in the future is a problem", sample_date_problem(date(3036, 7, 14), today) ==
      "sample date 3036-07-14 is in the future")
check("tomorrow is a problem", sample_date_problem(date(2026, 12, 4), today) is not None)
check("today is fine", sample_date_problem(today, today) is None)
check("before the earliest plausible date is a problem",
      sample_date_problem(date(2009, 12, 31), today) == "sample date 2009-12-31 is implausibly old")
check("the cutoff is 2010 (Nantucket testing predates 2020)", EARLIEST_PLAUSIBLE_SAMPLE_DATE == date(2010, 1, 1))
check("2015 is fine", sample_date_problem(date(2015, 6, 1), today) is None)
check("the earliest plausible date itself is fine", sample_date_problem(EARLIEST_PLAUSIBLE_SAMPLE_DATE, today) is None)
check("a missing date is left to the existing rules", sample_date_problem(None, today) is None)

# 2. Board of Health crawler
engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
Base.metadata.create_all(engine, tables=[PfasResult.__table__, SeenDocument.__table__,
                                         SourceDiscoveryResult.__table__])
Session = sessionmaker(bind=engine)
lf.SessionLocal = Session
md.SessionLocal = Session
lf.resolve_location = lambda m, p: {"neighborhood": "Mid-Island"}

REPORT = ("Barnstable County Health Laboratory\nCollection Address:12 Example Road, Nantucket, MA\n"
          "Sampled:7/14/2026 07:00 By:\nND ng/L 2.00 0.653 1PERFLUOROOCTANOIC ACID-PFOA\n"
          "ND ng/L 2.00 0.653 1PFAS6\n")
lf._parse_report = lambda page, doc_id: lf._parse_report_text(REPORT)
stats = {"skipped_seen": 0, "new_docs_found": 0, "new_docs_parsed": 0, "parse_errors": 0, "errors": [],
         "held_reports": 0, "failed_folders": []}
lf._process_document(None, stats, {"id": "425046", "name": "PFAS_Sampling_30360714"}, "21", "21 80")
lf._process_document(None, stats, {"id": "100", "name": "PFAS_Sampling_20090101"}, "21", "21 81")
lf._process_document(None, stats, {"id": "200", "name": "PFAS_Sampling_20260714"}, "21", "21 82")
with Session() as db:
    held = {h["doc_id"]: h for h in held_reports.list_held(db)}
    published = {str(r.laserfiche_doc_id): r.sample_date for r in db.query(PfasResult).all()}
check("the 3036 report is held for hand entry, not published",
      "425046" in held and "425046" not in published, f"held={set(held)} published={published}")
check("the hold says why", held.get("425046", {}).get("reason") == "sample date 3036-07-14 is in the future",
      held.get("425046"))
check("an implausibly old report is held", "100" in held and "100" not in published)
check("a good date still publishes", published.get("200") == date(2026, 7, 14), published)
check("held reports are counted", stats["held_reports"] == 2, stats)

# 2b. No date anywhere: held, not published without a date (PRD 4.2)
NO_DATE = REPORT.replace("Sampled:7/14/2026 07:00 By:\n", "")
lf._parse_report = lambda page, doc_id: lf._parse_report_text(NO_DATE)
lf._process_document(None, stats, {"id": "300", "name": "PFAS_Sampling_Report"}, "21", "21 83")
lf._process_document(None, stats, {"id": "301", "name": "PFAS_Sampling_20260714"}, "21", "21 84")
lf._parse_report = lambda page, doc_id: lf._parse_report_text(REPORT)
lf._process_document(None, stats, {"id": "302", "name": "PFAS_Sampling_Report"}, "21", "21 85")
with Session() as db:
    held = {h["doc_id"]: h for h in held_reports.list_held(db)}
    published = {str(r.laserfiche_doc_id): r.sample_date for r in db.query(PfasResult).all()}
check("no date in the name or the text: held, not published", "300" in held and "300" not in published,
      f"held={set(held)} published={published}")
check("the hold says why", held.get("300", {}).get("reason") == "no sample date in the file name or the report",
      held.get("300"))
check("a date in the name alone still publishes", published.get("301") == date(2026, 7, 14), published)
check("a date in the text alone still publishes", published.get("302") == date(2026, 7, 14), published)
check("nothing is published without a date", all(d is not None for d in published.values()), published)

# 3. MassDEP crawler
geocoded = []
md._geocode_location = lambda loc: geocoded.append(loc["well_id"]) or {"lat": 41.28, "lng": -70.1, "clean_address": None, "review_needed": False, "geocode_method": "test"}
md.lookup_neighborhood = lambda lat, lng: "Mid-Island"
md_stats = {"errors": [], "new_docs_parsed": 0}
for well, when in (("FUTURE_W", "07/14/3036"), ("OLD_W", "01/01/1999"), ("GOOD_W", "07/14/2026")):
    md._save_location({"well_id": well, "sample_date": when, "medium": "groundwater", "compounds": {},
                       "pfas6": 0, "status": "NON-DETECT"}, "https://example.org/doc.pdf", md_stats)
with Session() as db:
    stored = {r.sample_location for r in db.query(SourceDiscoveryResult).all()}
check("MassDEP: future and old samples are not stored; a good one is", stored == {"GOOD_W"}, stored)
check("MassDEP: a held sample is never sent to the geocoder", geocoded == ["GOOD_W"], geocoded)
check("MassDEP: both are listed in the run's errors",
      [e["error"] for e in md_stats["errors"]] == ["FUTURE_W: sample date 3036-07-14 is in the future",
                                                   "OLD_W: sample date 1999-01-01 is implausibly old"],
      md_stats["errors"])
check("MassDEP: both are kept for the operator email",
      [(loc, why) for _, loc, why in md_stats.get("date_held", [])] ==
      [("FUTURE_W", "sample date 3036-07-14 is in the future"), ("OLD_W", "sample date 1999-01-01 is implausibly old")],
      md_stats.get("date_held"))

# 3b. The operator email for skipped MassDEP samples
from app.notifications import email  # noqa: E402
sent = []
email.settings.resend_api_key, email.settings.operator_email = "test-key", "operator@example.org"
email.resend.Emails.send = lambda msg: sent.append(msg)
ok = email.send_massdep_date_alert(md_stats["date_held"])
check("the operator email is sent", ok and len(sent) == 1 and sent[0]["to"] == ["operator@example.org"], sent)
body = sent[0]["html"] if sent else ""
check("it names each sample, its reason and its PDF (without the #location)",
      "FUTURE_W: sample date 3036-07-14 is in the future" in body and "OLD_W" in body
      and 'href="https://example.org/doc.pdf"' in body and "before Jan 1, 2010" in body, body)
check("the subject says how many", sent and sent[0]["subject"].startswith("ACKuifer: 2 MassDEP sample(s) skipped"))
md_src = open(md.__file__).read()
check("the MassDEP run sends it after the run is recorded",
      md_src.index("send_massdep_date_alert(stats[\"date_held\"])") > md_src.index("run.status = final_status"))

# 4. Admin hand entry
check("admin: a future date is refused", admin._held_entry("0", "3036-07-14")[2] == "future-date")
check("admin: an implausibly old date is refused", admin._held_entry("0", "2009-12-31")[2] == "old-date")
check("admin: a good date is accepted", admin._held_entry("0", "2026-07-14")[2] is None)
check("admin: the old-date message names the earliest date",
      admin.MESSAGES["held-old-date"][1] == "Not saved: the sample date is before Jan 1, 2010.",
      admin.MESSAGES.get("held-old-date"))

print()
if failures:
    print(f"{len(failures)} FAILED")
    sys.exit(1)
print("All sample-date guard checks passed")
