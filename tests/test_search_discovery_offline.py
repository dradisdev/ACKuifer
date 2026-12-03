"""Offline test of D-13 search-based discovery. No network, no DB, no browser.

Proves: the name rule keeps result-like names and drops letters and custody forms;
map and parcel come out of a portal path as the folder walk would see them; the
search pages through every result; new reports are processed and known or
excluded ones skipped; the coverage checks mark the run degraded (search short of
its hit count, known reports gone, a path lookup failing); a report outside any
parcel folder is held; a persistent bot check stops the run; and the report-text
cleanup no longer backtracks on a document without its anchor words.
Run: python3 tests/test_search_discovery_offline.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DATABASE_URL", "postgresql://offline:offline@localhost:1/offline")

from app.scrapers import laserfiche as lf  # noqa: E402
from app.config import settings  # noqa: E402

ROOT = r"\Department Archive\Health\Property Files"

# Name shapes found on the portal 2026-12-02 (house numbers replaced: the repo is public).
REPORT_NAMES = [
    "PFAS_Sampling_20260526", "PFAS_and_Well_Sampling_20250730", "PFAS_Well_Sampling_20260318",
    "PFAS_WQ_Sampling_20260706", "20260623_PFAS_WQ_Sampling", "PFAS_WQ_20260401",
    "PFAS_Water_Quality_Sampling_20250804", "Well_Sampling_incl_PFAS_20251112",
    "Well_Sampling_inclu_PFAS_20260603", "Well_PFAS_Sampling_20240408",
    "20260127_Completion_Report_Inclu_PFAS_WQ_Sampling", "Completion Report_incl_PFAS_WQ_Sampling",
    "Well Completion Reports_inclu PFAS Sampling", "20260522_PFAS_and_WQ_Sampling",
    "PFAS_WQ_Sampl[ing_20260513", "PFAS - results", "PFAS", "Example Lane - PFAS Test Tesults",
    "Example Road - PFAS Test Result", "Example_PFAS", "PFAS Sample 10/6/2023",
    "PFAS_Sampling_20260609_irrigation",
]
EXCLUDED_NAMES = [
    "PFAS enforcement letter, 4/5/2024", "PFAS enforcement letter, 4/4/24", "PFAS letter, 4/2024",
    "Chain of Custody - PFAS sample", "PFAS Chain of Custody Form",
]


class FakePortal:
    """Stands in for lf._portal_call: the search service and document info."""

    def __init__(self, docs, hit_count=None, page_cap=None, broken_paths=()):
        self.docs = docs  # {doc_id: (name, path)}
        self.hit_count = len(docs) if hit_count is None else hit_count
        self.page_cap = page_cap  # serve at most this many results in total
        self.broken_paths = set(broken_paths)
        self.search_calls = 0

    def __call__(self, page, svc, body):
        if svc.startswith("SearchService"):
            self.search_calls += 1
            ids = sorted(self.docs, key=int)
            if self.page_cap is not None:
                ids = ids[:self.page_cap]
            chunk = ids[body["startIdx"]:body["endIdx"]]
            return {"hitCount": self.hit_count, "searchUUID": "u1", "failed": False,
                    "results": [{"entryId": int(i), "name": self.docs[i][0]} for i in chunk]}
        doc = str(body["entryId"])
        if doc in self.broken_paths:
            return None
        return {"metadata": {"path": self.docs[doc][1]}}


def path(*parts):
    return "\\".join((ROOT,) + parts)


def run_discovery(portal, known=(), map_filter=None):
    processed, held = [], []
    lf._portal_call = portal
    lf._known_doc_ids = lambda: set(known)
    lf._process_document = lambda page, stats, doc, m, p: processed.append((doc["id"], doc["name"], m, p))
    lf._hold = lambda stats, doc_id, reason, *a: held.append((doc_id, reason))
    stats = {"short_folders": [], "failed_folders": [], "errors": []}
    lf._discover_by_search(None, stats, map_filter, lambda: None)
    return stats, processed, held


def main() -> int:
    failures = []

    def check(name, cond, detail=""):
        print(("PASS " if cond else "FAIL ") + name + ("" if cond else f"  {detail}"))
        if not cond:
            failures.append(name)

    real = (lf._portal_call, lf._known_doc_ids, lf._process_document, lf._hold)
    settings.laserfiche_search_page_size = 2  # force paging
    settings.laserfiche_search_known_missing_max = 1

    # 1) name rule
    kept = [n for n in REPORT_NAMES if not lf.name_is_report(n)]
    check("result-like names are read", not kept, kept)
    let_in = [n for n in EXCLUDED_NAMES if lf.name_is_report(n)]
    check("letters and custody forms are skipped", not let_in, let_in)
    check("a name without PFAS is skipped", not lf.name_is_report("Well_Sampling_20250101"))

    # 2) map and parcel from a path
    cases = [
        (path("Maps 20-29", "21", "21 140", "Well", "Reports", "2026", "d"), ("21", "21 140")),
        (path("Maps 50-59", "59.4", "59.4 41", "Well post 2020", "d"), ("59", "59.4 41")),
        (path("Maps 60-69", "66", "66 47 & 47.1", "Well", "Reports", "2025", "d"), ("66", "66 47 & 47.1")),
        (path("Maps 40-49", "42.3.3", "42.3.3 72", "d"), ("42", "42.3.3 72")),
        (path("Maps 50-59", "56", "56 315", "Well", "d"), ("56", "56 315")),
        (path("Maps 60-69", "65-76 portion 3B", "d"), None),  # loose in a map folder
        (r"\Department Archive\Health\Other\Maps 20-29\21\21 1\d", None),  # outside Property Files
    ]
    for p, want in cases:
        got = lf.location_from_path(p)
        check(f"path -> {want}", got == want, got)
    m, parcel = lf.location_from_path(cases[1][0])
    check("sub-map parsed like the walk", lf._parse_parcel_folder_name(m, parcel) == ("59.4", "41"))

    # 3) a normal run: paging, new vs known vs excluded
    docs = {
        "100": ("PFAS_Sampling_20260526", path("Maps 20-29", "21", "21 140", "Well", "Reports", "2026", "x")),
        "101": ("PFAS_WQ_Sampling_20260706", path("Maps 80-89", "80", "80 56", "Well", "x")),
        "102": ("PFAS Chain of Custody Form", path("Maps 90-99", "91", "91 109", "Well", "2026", "x")),
        "103": ("PFAS_Sampling_20250101", path("Maps 20-29", "21", "21 2", "Well", "Reports", "2025", "x")),
        "104": ("Well_Sampling_incl_PFAS_20251112", path("Maps 50-59", "59.4", "59.4 41", "Water", "x")),
    }
    portal = FakePortal(docs)
    stats, processed, held = run_discovery(portal, known={"103"})
    check("search paged through every result", portal.search_calls == 3, portal.search_calls)
    check("new reports processed, known and excluded skipped",
          [p[0] for p in processed] == ["100", "101", "104"], processed)
    check("map and parcel passed to the parser", processed[2][2:] == ("59", "59.4 41"), processed[2])
    check("clean run: no short or failed entries", not stats["short_folders"] and not stats["failed_folders"], stats)
    check("clean run status success", lf._final_status(stats, None)[0] == "success")
    check("excluded names counted", stats.get("excluded_names") == 1, stats)

    # 4) search lists fewer than its own hit count -> degraded
    stats, processed, _ = run_discovery(FakePortal(docs, hit_count=7))
    check("short search recorded", any("portal search" in s["name"] for s in stats["short_folders"]), stats)
    check("short search -> degraded", lf._final_status(stats, None)[0] == "degraded")

    # 5) known reports gone from the search
    stats, _, _ = run_discovery(FakePortal(docs), known={"103", "999"})
    check("one known report gone (within the limit) -> not degraded", not stats["short_folders"], stats)
    stats, _, _ = run_discovery(FakePortal(docs), known={"103", "998", "999"})
    check("too many known reports gone -> degraded",
          lf._final_status(stats, None)[0] == "degraded", stats)

    # 6) a path lookup fails -> not processed, degraded, retried next run
    stats, processed, held = run_discovery(FakePortal(docs, broken_paths={"101"}))
    check("failed path lookup not processed", "101" not in [p[0] for p in processed], processed)
    check("failed path lookup -> degraded", lf._final_status(stats, None)[0] == "degraded", stats)

    # 7) a report outside any parcel folder is held, not processed
    loose = dict(docs, **{"105": ("PFAS_Sampling_20250611", path("Maps 60-69", "65-76 portion 3B", "x"))})
    stats, processed, held = run_discovery(FakePortal(loose), known={"103"})
    check("loose report held for hand entry", [h[0] for h in held] == ["105"], held)
    check("held loose report doesn't degrade the run", lf._final_status(stats, None)[0] == "success", stats)

    # 8) map filter
    stats, processed, _ = run_discovery(FakePortal(docs), known={"103"}, map_filter="21")
    check("map filter keeps only that map", [p[0] for p in processed] == ["100"], processed)

    lf._portal_call, lf._known_doc_ids, lf._process_document, lf._hold = real

    # 9) persistent bot check stops the run
    class BlockedPage:
        def wait_for_timeout(self, ms): pass
        def evaluate(self, js, args): return [403, "<html>challenges.cloudflare.com</html>"]
    try:
        lf._portal_call(BlockedPage(), "SearchService.aspx/GetSearchListing", {})
        raised = False
    except lf.PortalBlockedError:
        raised = True
    check("persistent bot check stops the run", raised)

    class FailingPage(BlockedPage):
        def evaluate(self, js, args): return [500, "error"]
    check("server error returns None (caller degrades)", lf._portal_call(FailingPage(), "x", {}) is None)

    # 10) text cleanup on a long document with none of the anchor words
    form = "Fit window\n2\n" + "\n".join(f"Chain of custody line {i}" for i in range(2000)) + "\n"
    t0 = time.time()
    lf._strip_ui_chrome(form)
    check("cleanup of a 2000-line form is fast", time.time() - t0 < 1.0, f"{time.time() - t0:.2f}s")
    report = "x\n2\nFit width\n400%\nMassachusetts lab\nPFOS 1.2\n"
    check("cleanup still trims the viewer block", lf._strip_ui_chrome(report).startswith("x\nMassachusetts"),
          repr(lf._strip_ui_chrome(report)))

    # 11) per-report time limit (backstop)
    import re
    settings.laserfiche_report_parse_time_limit_s = 1
    runaway = re.compile(r"^2\n(?:.*?\n)*?(?=Massachusetts)", re.M | re.S)  # the pre-fix pattern
    t0 = time.time()
    try:
        with lf._text_parse_time_limit():
            runaway.sub("", "2\n" + "\n".join("x" * 5 for _ in range(80)) + "\n", count=1)
        stopped = False
    except lf.ReportTimeLimit:
        stopped = True
    check("parse time limit stops a runaway regex", stopped and time.time() - t0 < 5, f"{time.time() - t0:.1f}s")
    with lf._text_parse_time_limit():
        quick = lf._strip_ui_chrome("2\nPFAS ok\n")
    check("parse time limit leaves normal parsing alone", quick == "PFAS ok\n", repr(quick))

    try:
        lf._check_deadline(time.monotonic() - 1, "page 3 of 5")
        hit = False
    except lf.ReportTimeLimit as e:
        hit = "page 3 of 5" in str(e)
    check("browser deadline names the step it stopped at", hit)
    lf._check_deadline(None, "x")  # no deadline: no-op

    class PagedViewer:
        clicks = 0
        def query_selector(self, sel):
            return self
        def is_visible(self):
            return True
        def click(self):
            PagedViewer.clicks += 1
        def wait_for_timeout(self, ms):
            pass
        def inner_text(self, sel):
            return "body"
    try:
        lf._collect_pages(PagedViewer(), "x\n / 5 \nreport", time.monotonic() - 1)
        stopped = False
    except lf.ReportTimeLimit:
        stopped = True
    check("page reading stops at the deadline", stopped and PagedViewer.clicks == 0, PagedViewer.clicks)

    # a report that hits the limit is held, and the run carries on
    class FakeSession:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def query(self, *a): return self
        def filter_by(self, **k): return self
        def first(self): return None
        def add(self, row): pass
        def commit(self): pass
    held = []
    real_session, real_parse, real_hold = lf.SessionLocal, lf._parse_report, lf._hold
    lf.SessionLocal = FakeSession
    def slow_report(page, doc_id):
        raise lf.ReportTimeLimit("reading took over 300 s (stopped at page 9 of 40)")
    lf._parse_report = slow_report
    lf._hold = lambda stats, doc_id, reason, *a: held.append((doc_id, reason))
    stats = {"new_docs_found": 0, "new_docs_parsed": 0, "parse_errors": 0, "errors": [],
             "failed_folders": [], "short_folders": []}
    lf._process_document(None, stats, {"id": "500", "name": "PFAS_WQ_Sampling_20260601"}, "21", "21 140")
    lf.SessionLocal, lf._parse_report, lf._hold = real_session, real_parse, real_hold
    check("report over the limit is held with the reason", held == [("500", "reading took over 300 s (stopped at page 9 of 40)")], held)
    check("time limit doesn't degrade the run", lf._final_status(stats, None)[0] == "success", stats)

    print(f"\n{len(failures)} failure(s)" if failures else "\nALL PASS")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
