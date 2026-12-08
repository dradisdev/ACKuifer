"""Laserfiche PFAS report scraper — full-island traversal.

Integrates prototype code from prototype/pfas_monitor/pfas_monitor_v2.py
and prototype/pfas_monitor/test_report_parser.py.

Discovery (D-13): by default the portal's own search service lists every
document under Property Files whose name contains "PFAS", wherever it is filed;
its folder path gives the map and parcel. The folder walk below
(LASERFICHE_DISCOVERY=folders) is kept as a fallback.

Folder-walk hierarchy per PRD Section 4.1:
  Property Files/
    Maps 01-09/ → Map 02/, Map 03/, ...
    Maps 10-19/ → Map 10/, Map 11/, ...
    ...
    Maps 90-99/ → Map 90/, ... Map 98/
      [Parcel folder]/ → Well/ → Reports/ → 2025/ → PFAS_Sampling_YYYYMMDD
"""

import json
import logging
import re
import signal
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Optional

from playwright.sync_api import sync_playwright, Page

from app.config import (
    settings, classify_result_status, FALLBACK_NEIGHBORHOOD, MCL, NOTIFIABLE_RUN_STATUSES, PFAS_COMPOUNDS,
    LASERFICHE_EXCLUDED_NAME_WORDS, LASERFICHE_FOLDER_WALK_PREFIXES, LASERFICHE_PROPERTY_FILES_PATH,
    LASERFICHE_SEARCH_NAMES, sample_date_problem,
)
from app.database import SessionLocal
from app.models.results import PfasResult
from app.models.scraper import SeenDocument, ScrapeRun
from app.geo import resolve_location
from app.geo.street_names import street_from_address
from app.held_reports import hold_report, send_held_alert
from app.scrapers.report_totals import (
    HOLD_ND_CONTRADICTED,
    certified_total,
    contradicts_nd,
    layout_compounds,
    trace_below_limit,
)

logger = logging.getLogger(__name__)

# Laserfiche viewer UI chrome that contaminates plain-text extraction
UI_GARBAGE = [
    "Fit window", "Fit width", "Fit height",
    "400%", "200%", "100%", "75%", "50%", "25%",
    "View images", "Text mode",
]


# =============================================================================
# URL helpers
# =============================================================================

def _browse_url(folder_id: str) -> str:
    return (
        f"{settings.laserfiche_base_url}/Portal/Browse.aspx"
        f"?id={folder_id}&repo={settings.laserfiche_repo_id}"
    )


def _doc_url(doc_id: str) -> str:
    return (
        f"{settings.laserfiche_base_url}/Portal/DocView.aspx"
        f"?id={doc_id}&repo={settings.laserfiche_repo_id}"
    )


def _parse_parcel_folder_name(parent_map_number: str, folder_name: str) -> tuple[str, str]:
    """Parse a Laserfiche parcel folder name into (map_number, parcel_number).

    Handles Nantucket assessor folder naming where a parcel folder inside
    a parent "Map XX" Laserfiche folder may belong to either:
      - the parent integer map         ("21 80"    → map="21",   parcel="80")
      - a decimal-extended sub-map     ("59.4 140" → map="59.4", parcel="140")

    Multi-parcel folder names ("21 37 & 122", "20, 21") are preserved as-is
    in parcel_number; the display layer in app/routers/api.py splits and
    resolves them at read time.

    Returns (parent_map_number, folder_name) unchanged if the folder name
    doesn't start with parent_map_number or a sub-map of it.
    """
    parts = folder_name.split(maxsplit=1)
    if len(parts) != 2:
        return (parent_map_number, folder_name)

    candidate_map, rest = parts
    if candidate_map == parent_map_number:
        return (parent_map_number, rest)
    if candidate_map.startswith(parent_map_number + "."):
        return (candidate_map, rest)

    return (parent_map_number, folder_name)


# =============================================================================
# Playwright navigation helpers (from prototype)
# =============================================================================

class PortalBlockedError(RuntimeError):
    """The portal's bot check (Cloudflare) kept refusing us; stop the run."""


# Markers of the Cloudflare "Performing security verification" page that the
# portal serves instead of the folder when it rate-limits a client.
_BLOCK_STATUSES = (403, 429)
_BLOCK_TEXT_MARKERS = ("Performing security verification", "challenges.cloudflare.com")

# Consecutive folders that stayed blocked after every retry, across the run.
# Reset by reset_block_state() at the start of each run.
_block_state = {"consecutive": 0}


def reset_block_state() -> None:
    _block_state["consecutive"] = 0


def _is_blocked(page: Page, response) -> bool:
    if response is not None and response.status in _BLOCK_STATUSES:
        return True
    try:
        html = page.content()
    except Exception:
        return False
    return any(marker in html for marker in _BLOCK_TEXT_MARKERS)


def _navigate_and_wait(
    page: Page,
    folder_id: str,
    label: str = "",
    failures: Optional[list] = None,
) -> bool:
    """Open a folder, retrying on failure, timeout or bot check.

    Pauses before every load to keep the request rate polite. A bot-check
    page is never treated as an empty folder: we back off and retry, and if
    it persists the folder is recorded as blocked. After too many blocked
    folders in a row, PortalBlockedError stops the run so it can't finish
    as a hollow "success". Folders that still fail are appended to
    `failures` (when given) so the run reports them instead of skipping
    them silently.
    """
    attempts = 1 + settings.laserfiche_nav_retries
    last_error = "unknown"
    blocked = False
    for attempt in range(1, attempts + 1):
        page.wait_for_timeout(settings.laserfiche_folder_delay_ms)
        try:
            response = page.goto(_browse_url(folder_id), timeout=30000)
            blocked = _is_blocked(page, response)
            if not blocked:
                page.wait_for_load_state("networkidle", timeout=15000)
                page.wait_for_timeout(2000)
                blocked = _is_blocked(page, None)
            if not blocked:
                _block_state["consecutive"] = 0
                return True
            last_error = "blocked by portal bot check (Cloudflare)"
        except Exception as e:
            last_error = str(e)
            blocked = False
        logger.warning(
            "Error navigating to folder %s (%s), attempt %d/%d: %s",
            folder_id, label or "?", attempt, attempts, last_error,
        )
        if blocked and attempt < attempts:
            page.wait_for_timeout(settings.laserfiche_block_backoff_seconds * 1000)

    logger.error("Giving up on folder %s (%s) after %d attempts", folder_id, label or "?", attempts)
    if failures is not None:
        failures.append({"id": folder_id, "name": label, "error": last_error[:200]})
    if blocked:
        _block_state["consecutive"] += 1
        if _block_state["consecutive"] >= settings.laserfiche_max_consecutive_blocks:
            raise PortalBlockedError(
                f"Portal bot check blocked {_block_state['consecutive']} folders in a row "
                f"(last: {label or folder_id}); stopping the run"
            )
    return False


# =============================================================================
# D-13: search-based discovery
# =============================================================================

_PORTAL_CALL_JS = """async ([svc, body]) => {
    const r = await fetch('/Portal/' + svc, {method: 'POST',
        headers: {'Content-Type': 'application/json; charset=utf-8'},
        body: JSON.stringify(body)});
    return [r.status, await r.text()];
}"""


def _portal_call(page: Page, svc: str, body: dict) -> Optional[dict]:
    """POST to one of the portal's JSON services from inside an open portal page.

    Returns the response's "data", or None after the retries fail. A bot check
    is retried after the usual back-off; if it persists, PortalBlockedError stops
    the run, as for folder loads.
    """
    attempts = 1 + settings.laserfiche_nav_retries
    blocked = False
    for attempt in range(1, attempts + 1):
        page.wait_for_timeout(settings.laserfiche_search_delay_ms)
        try:
            status, text = page.evaluate(_PORTAL_CALL_JS, [svc, body])
            blocked = status in _BLOCK_STATUSES or any(m in text for m in _BLOCK_TEXT_MARKERS)
            if not blocked and status == 200:
                return json.loads(text).get("data")
            error = "blocked by portal bot check (Cloudflare)" if blocked else f"HTTP {status}"
        except Exception as e:
            blocked, error = False, str(e)[:200]
        logger.warning("Portal call %s failed, attempt %d/%d: %s", svc, attempt, attempts, error)
        if blocked and attempt < attempts:
            page.wait_for_timeout(settings.laserfiche_block_backoff_seconds * 1000)
    if blocked:
        raise PortalBlockedError(f"Portal bot check blocked {svc}; stopping the run")
    return None


def name_is_report(name: str) -> bool:
    """A searched PFAS document worth reading: not a letter, notice or custody form."""
    upper = (name or "").upper()
    return "PFAS" in upper and not any(w in upper for w in LASERFICHE_EXCLUDED_NAME_WORDS)


def location_from_path(path: str) -> Optional[tuple[str, str]]:
    """(map_number, parcel_folder_name) from a document's portal path, as the
    folder walk would see them: Property Files / Maps NN-NN / <map> / <parcel> / ... / doc.

    The map number is the first number in the map folder's name, as in the walk;
    _parse_parcel_folder_name then handles sub-maps ("59.4 41") and multi-parcel
    names. None when the document isn't inside a parcel folder.
    """
    root = LASERFICHE_PROPERTY_FILES_PATH.strip("\\").split("\\")
    parts = (path or "").strip("\\").split("\\")
    if parts[:len(root)] != root:
        return None
    rest = parts[len(root):]  # group, map, parcel, [folders...], document
    if len(rest) < 4 or not re.match(r"Maps?\s+\d", rest[0], re.IGNORECASE):
        return None
    map_match = re.search(r"(\d+)", rest[1])
    if not map_match:
        return None
    return map_match.group(1), rest[2]


def _search_documents(page: Page, term: str) -> tuple[int, dict]:
    """Every document under Property Files whose name matches term.

    Returns (the search's own hit count, {doc_id: name}). Stops early, with
    fewer than the hit count, if a page of results can't be fetched; the caller
    marks the run degraded.
    """
    syn = f'({{LF:Name="{term}", Type="D"}}) & {{LF:LOOKIN="{LASERFICHE_PROPERTY_FILES_PATH}"}}'
    found: dict = {}
    total, uuid, start = None, None, 0
    while total is None or start < total:
        body = {
            "repoName": settings.laserfiche_repo_id, "searchSyn": syn, "searchUuid": uuid,
            "sortColumn": "", "startIdx": start, "endIdx": start + settings.laserfiche_search_page_size,
            "getNewListing": uuid is None, "sortOrder": 2, "displayInGridView": False,
        }
        data = _portal_call(page, "SearchService.aspx/GetSearchListing", body)
        if not data or data.get("failed"):
            logger.error("Search %s failed at result %d: %s", term, start, (data or {}).get("errMsg"))
            break
        total, uuid = data.get("hitCount", 0), data.get("searchUUID")
        rows = data.get("results") or []
        if not rows:
            break
        for row in rows:
            found[str(row["entryId"])] = row.get("name", "")
        start += len(rows)
    logger.info("Search %s: %d of %d documents listed", term, len(found), total or 0)
    return total or 0, found


def _document_path(page: Page, doc_id: str) -> Optional[str]:
    data = _portal_call(page, "DocumentService.aspx/GetBasicDocumentInfo",
                        {"repoName": settings.laserfiche_repo_id, "entryId": int(doc_id)})
    try:
        return data["metadata"]["path"]
    except (TypeError, KeyError):
        return None


def _known_doc_ids() -> set:
    with SessionLocal() as db:
        rows = db.query(SeenDocument.doc_key).filter(SeenDocument.source == "laserfiche").all()
    return {r[0] for r in rows}


def _discover_by_search(page: Page, stats: dict, map_filter: Optional[str], heartbeat) -> None:
    """List every PFAS document through the portal search and process the new ones.

    Coverage checks (D-2, D-13): the run is degraded when the search lists fewer
    documents than its own hit count, when a new document's path can't be read,
    or when more than laserfiche_search_known_missing_max reports already in
    seen_documents are missing from the search.
    """
    found: dict = {}
    for term in LASERFICHE_SEARCH_NAMES:
        total, docs = _search_documents(page, term)
        if len(docs) < total:
            stats["short_folders"].append({"name": f"portal search {term}", "collected": len(docs), "expected": total})
        found.update(docs)
    stats["search_total"] = len(found)

    known = _known_doc_ids()
    dropped = sorted(k for k in known if k.isdigit() and k not in found)
    if dropped:
        logger.warning("%d known report(s) not in the search: %s", len(dropped), ", ".join(dropped[:50]))
    if len(dropped) > settings.laserfiche_search_known_missing_max:
        stats["short_folders"].append({
            "name": "known reports missing from the portal search",
            "collected": len(known) - len(dropped), "expected": len(known),
        })

    excluded = sorted((i for i, n in found.items() if not name_is_report(n)), key=int)
    stats["excluded_names"] = len(excluded)
    new = sorted((i for i, n in found.items() if name_is_report(n) and i not in known), key=int)
    logger.info("Search found %d PFAS documents: %d new, %d excluded by name (letters, forms)",
                len(found), len(new), len(excluded))

    for doc_id in new:
        heartbeat()
        path = _document_path(page, doc_id)
        if not path:
            # Not marked seen, so the next run tries again; this run is degraded.
            logger.error("Report %s (%s): path lookup failed", doc_id, found[doc_id])
            stats["failed_folders"].append({"id": doc_id, "name": f"report {doc_id} (path lookup failed)"})
            continue
        loc = location_from_path(path)
        if loc is None:
            # No parcel to place it on: the operator decides in /admin.
            _hold(stats, doc_id, f"filed outside a parcel folder ({path})", None, None,
                  _parse_sample_date_from_filename(found[doc_id]), {})
            continue
        map_number, parcel_name = loc
        if map_filter and map_number != map_filter:
            continue
        _process_document(page, stats, {"id": doc_id, "name": found[doc_id]}, map_number, parcel_name)


# Scroll the folder list one screen down. The list is a PrimeNG virtual
# scroller (.p-virtualscroller) that renders only the rows on screen. Before
# the fix, the crawler scrolled the first scrollable-looking div, which since
# July 2026 is an overflow:hidden wrapper (DIV.v-outer), so the list never moved
# and only the first screen (~30 rows) was collected.
_SCROLL_LIST_JS = """
async (redrawTimeoutMs) => {
    // Wait until the list has redrawn after a scroll, so the next read sees the
    // new rows rather than the old ones (otherwise a screen of rows is skipped).
    // The timeout keeps this from hanging if animation frames are throttled.
    const redrawn = () => new Promise((resolve) => {
        const t = setTimeout(resolve, redrawTimeoutMs);
        requestAnimationFrame(() => requestAnimationFrame(() => { clearTimeout(t); resolve(); }));
    });
    const isScrollable = (e) => {
        const oy = getComputedStyle(e).overflowY;
        return (oy === 'auto' || oy === 'scroll') && e.scrollHeight > e.clientHeight + 1;
    };
    let el = null;
    for (const v of document.querySelectorAll('.p-virtualscroller')) {
        if (isScrollable(v)) { el = v; break; }
    }
    if (!el) {
        // Fallback: nearest scrollable ancestor of a folder/document link.
        const link = document.querySelector('a[href*="Browse"], a[href*="DocView"]');
        let e = link ? link.parentElement : null;
        while (e && !isScrollable(e)) e = e.parentElement;
        el = e;
    }
    if (!el) return {scrollable: false, atBottom: true};
    el.scrollTop = el.scrollTop + Math.max(el.clientHeight - 40, 40);
    await redrawn();
    return {
        scrollable: true,
        atBottom: el.scrollTop + el.clientHeight >= el.scrollHeight - 2,
    };
}
"""

_ENTRY_COUNT_RE = re.compile(r"\b(\d[\d,]*)\s+Entr(?:y|ies)\b")
# An empty folder shows this in the table instead of an "N Entries" figure.
_EMPTY_FOLDER_RE = re.compile(r"\bNo results found\b", re.IGNORECASE)


def _parse_entry_count(text: str) -> Optional[int]:
    """Parse the portal's "N Entries" figure from page text (0 for an empty folder)."""
    match = _ENTRY_COUNT_RE.search(text or "")
    if match:
        return int(match.group(1).replace(",", ""))
    return 0 if _EMPTY_FOLDER_RE.search(text or "") else None


def _read_entry_count(page: Page) -> Optional[int]:
    """The portal's own count of entries in the open folder, or None."""
    try:
        return _parse_entry_count(page.inner_text("body"))
    except Exception:
        return None


def _list_folder(page: Page, label: str, stats: dict) -> list[dict]:
    """List the open folder and record it in stats["short_folders"] if it came
    up short of the portal's "N Entries" figure (D-2 coverage guard)."""
    links = _extract_all_links_with_scroll(page)
    expected = _read_entry_count(page)
    if expected is not None and len(links) < expected:
        logger.warning("Short listing: %s collected %d of %d", label, len(links), expected)
        stats["short_folders"].append({"name": label, "collected": len(links), "expected": expected})
    return links


def _final_status(stats: dict, map_filter: Optional[str]) -> tuple[str, Optional[str]]:
    """Status for a run that finished without crashing.

    "degraded": some folder was short or failed to load, so coverage is incomplete.
    "partial": a clean run limited to one map (a test run, not a full crawl).
    "success": a clean full run.
    """
    short, failed = stats["short_folders"], stats["failed_folders"]
    if short or failed:
        cap = settings.laserfiche_degraded_folder_names_max
        names = [f"{f['name']} ({f['collected']}/{f['expected']})" for f in short]
        names += [f"{f['name']} (failed to load)" for f in failed]
        message = f"{len(short)} short folder(s), {len(failed)} failed folder(s): " + ", ".join(names[:cap])
        if len(names) > cap:
            message += f", and {len(names) - cap} more"
        return "degraded", message[:2000]
    if map_filter:
        return "partial", None
    return "success", None


def _collect_visible_links(page: Page, all_items: dict) -> None:
    for selector, kind in (('a[href*="Browse"]', "folder"), ('a[href*="DocView"]', "document")):
        for link in page.query_selector_all(selector):
            try:
                href = link.get_attribute("href") or ""
                name = link.inner_text().strip().split("\n")[0]
                match = re.search(r"id=(\d+)", href)
                if match and name:
                    item_id = match.group(1)
                    if item_id not in all_items:
                        all_items[item_id] = {"type": kind, "id": item_id, "name": name}
            except Exception:
                pass


def _extract_all_links_with_scroll(page: Page, max_scrolls: Optional[int] = None) -> list[dict]:
    """Scroll the folder's virtual list to the bottom and collect every link.

    Stops when the list is at the bottom (or doesn't scroll) and the last
    few passes found nothing new, or at the max_scrolls safety cap.
    """
    cap = max_scrolls or settings.laserfiche_max_scroll_passes
    stale_limit = settings.laserfiche_stale_scroll_passes
    all_items: dict = {}
    stale = 0

    for _ in range(cap):
        before = len(all_items)
        _collect_visible_links(page, all_items)
        state = page.evaluate(_SCROLL_LIST_JS, settings.laserfiche_scroll_redraw_timeout_ms)
        page.wait_for_timeout(settings.laserfiche_scroll_settle_ms)
        stale = stale + 1 if len(all_items) == before else 0
        if state.get("atBottom") and stale >= stale_limit:
            break
    else:
        logger.warning("Scroll cap (%d passes) reached; listing may be incomplete", cap)

    _collect_visible_links(page, all_items)
    return list(all_items.values())


# =============================================================================
# Report parsing (from prototype, with address fix)
# =============================================================================

def _mcl_regex_pattern() -> str:
    """Build a regex fragment matching the MCL value as it appears in MassDEP
    DW Program forms. Handles integer MCL displayed without decimal ("20")
    and a possible future decimal form ("20.0", "18.5", etc.) so this won't
    silently break if the MA PFAS6 MCL is amended.
    """
    if MCL == int(MCL):
        # Integer MCL — accept either "20" or "20.0" form depending on lab
        return rf"{int(MCL)}(?:\.0+)?"
    # Decimal MCL — escape the dot for regex
    return re.escape(f"{MCL:g}")


def _extract_compound_value(
    content: str,
    short_name: str,
    long_name: str,
    is_dw_program: bool = False,
) -> Optional[float]:
    """Extract a compound value from report content. Returns None if not found, 0 if ND.

    When is_dw_program=True, uses a single targeted pattern that handles the
    MassDEP DW Program form's "MDL MRL VALUE" row layout where the MRL ("2.00")
    and VALUE are concatenated without a separator. The standard 1a/1b/1c/2
    patterns mis-fire on this layout (Pattern 2 captures only the trailing
    digit of the concatenated number due to regex backtracking) so we skip
    them entirely on DW Program forms.
    """
    if is_dw_program:
        # DW Program row format:
        #   "<CAS> (<SHORT>) <LONG NAME> <MDL> <MRL><VALUE>"
        # MRL is the MassDEP-mandated 2.00 ng/L Minimum Reporting Limit for
        # all PFAS6 compounds and is concatenated to VALUE in the rendered
        # plain-text. We anchor on (SHORT), then on the literal MRL, and
        # capture the trailing VALUE.
        m = re.search(
            rf"\({re.escape(short_name)}\)[^\n]+?\s+\d+\.\d+\s+2\.00(ND|\d+(?:\.\d+)?)",
            content,
            re.IGNORECASE,
        )
        if m:
            return 0.0 if m.group(1) == "ND" else float(m.group(1))
        return None

    # Pattern 1a: value ng/L ... LONG_NAME-SHORT_NAME
    m = re.search(
        rf"([\d.]+|ND)\s+ng/L\s+[\d.]+\s+[\d.]+\s+\d+{re.escape(long_name[:10])}[^\n]*-?{re.escape(short_name)}",
        content, re.IGNORECASE,
    )
    if m:
        return 0.0 if m.group(1) == "ND" else float(m.group(1))

    # Pattern 1b: value J? ng/L ... ACID-SHORT_NAME
    m = re.search(
        rf"([\d.]+|ND)\s*J?\s*ng/L[^\n]*ACID-{re.escape(short_name)}",
        content, re.IGNORECASE,
    )
    if m:
        return 0.0 if m.group(1) == "ND" else float(m.group(1))

    # Pattern 1c: value ng/L ... SHORT_NAME
    m = re.search(
        rf"([\d.]+|ND)\s+ng/L[^\n]*{re.escape(short_name)}\b",
        content, re.IGNORECASE,
    )
    if m:
        return 0.0 if m.group(1) == "ND" else float(m.group(1))

    # Pattern 2: (SHORT_NAME) ... value
    m = re.search(
        rf"\({re.escape(short_name)}\)[^\d]*[\d.]+\s+[\d.]+(ND|[\d.]+)",
        content, re.IGNORECASE,
    )
    if m:
        return 0.0 if m.group(1) == "ND" else float(m.group(1))

    return None


def _strip_ui_chrome(text: str) -> str:
    """Remove Laserfiche viewer UI garbage from extracted text."""
    for garbage in UI_GARBAGE:
        text = text.replace(garbage, "")
    # Also strip the zoom/mode block that appears before actual content.
    # Pattern: "2\n" followed by the viewer options then the report text.
    # D-13: one line per repeat ([^\n]*), not ".*?" under DOTALL: the old nested
    # lazy pattern backtracked exponentially on a document with none of these
    # words (a chain-of-custody form hung the parser for over 25 minutes).
    # Same matches on all 465 saved report texts.
    text = re.sub(
        r"^2\n(?:[^\n]*\n)*?(?=Massachusetts|Collection|Barnstable|Pace|PFAS|Sample)",
        "",
        text,
        count=1,
        flags=re.MULTILINE,
    )
    return text


def _extract_street_name(address: str) -> Optional[str]:
    """Street name from a full address, house number stripped, standard spelling."""
    return street_from_address(address)


class ReportBlocked(Exception):
    """The portal showed its bot check instead of the report."""


class ReportTimeLimit(Exception):
    """Reading one report took too long (D-13 backstop); the report is held."""


def _check_deadline(deadline: Optional[float], step: str) -> None:
    """Browser-side limit, checked between steps. Each Playwright call has its own
    timeout; this bounds the sum."""
    if deadline is not None and time.monotonic() > deadline:
        raise ReportTimeLimit(
            f"reading took over {settings.laserfiche_report_time_limit_s} s (stopped at {step})"
        )


@contextmanager
def _text_parse_time_limit():
    """Hard limit on pure-Python report parsing (a runaway regex, a stuck loop).

    Uses SIGALRM, so it only arms in the main thread (the cron run); elsewhere
    (the /admin button's thread) parsing runs without it. NEVER wrap a Playwright
    call in this: interrupting one deadlocks the browser connection (tested
    2026-12-02).
    """
    seconds = settings.laserfiche_report_parse_time_limit_s
    if threading.current_thread() is not threading.main_thread() or not hasattr(signal, "setitimer"):
        yield
        return

    def _on_alarm(signum, frame):
        raise ReportTimeLimit(f"parsing the report text took over {seconds} s")

    previous = signal.signal(signal.SIGALRM, _on_alarm)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def _viewer_page_count(body_text: str) -> Optional[int]:
    """The viewer toolbar's "/ N", which comes before the report text.

    Reports need not print "Page N of M", so only the viewer's own count says
    how many pages there are (D-10).
    """
    m = re.search(r"\n[ \t]*/[ \t]*(\d+)[ \t]*\n", body_text)
    return int(m.group(1)) if m else None


def _collect_pages(page: Page, first_body: str, deadline: Optional[float] = None) -> tuple[str, Optional[str]]:
    """Text of every page, plus why it is incomplete (None when all were read)."""
    total = _viewer_page_count(first_body)
    if total is None:
        return first_body, "the viewer showed no page count"
    if total > settings.laserfiche_report_max_pages:
        return first_body, f"report has {total} pages, over the {settings.laserfiche_report_max_pages}-page limit"
    bodies = [first_body]
    for n in range(2, total + 1):
        _check_deadline(deadline, f"page {n} of {total}")
        try:
            next_btn = page.query_selector('[aria-label*="next" i], [title*="next" i]')
            if not (next_btn and next_btn.is_visible()):
                break
            next_btn.click()
            page.wait_for_timeout(settings.laserfiche_report_page_wait_ms)
            bodies.append(page.inner_text("body"))
        except Exception:
            break
    if len(bodies) < total:
        return "\n".join(bodies), f"only {len(bodies)} of {total} pages could be read"
    return "\n".join(bodies), None


def _parse_report(page: Page, doc_id: str) -> Optional[dict]:
    """Open a Laserfiche document in plain-text mode and parse PFAS data.

    Returns None if the plain-text view could not be opened. Otherwise
    returns the dict produced by _parse_report_text, with hold_reason set if
    not every page could be read. Raises ReportBlocked on the bot check.

    This function does only the Playwright-driven work of fetching the
    plain-text content from Laserfiche. All parsing logic lives in
    _parse_report_text, which is a pure function over a string and
    therefore testable without a browser.
    """
    deadline = time.monotonic() + settings.laserfiche_report_time_limit_s
    response = page.goto(_doc_url(doc_id))
    page.wait_for_load_state("networkidle")
    if _is_blocked(page, response):
        raise ReportBlocked(f"bot check on document {doc_id}")
    page.wait_for_timeout(2000)
    _check_deadline(deadline, "opening the report")

    # Click "Plain Text" link
    clicked = False
    for selector in ['text="Plain Text"', 'text="plain text"', 'text="Plain text"', 'a:has-text("Plain Text")']:
        try:
            el = page.query_selector(selector)
            if el and el.is_visible():
                el.click()
                clicked = True
                break
        except Exception:
            continue

    if not clicked:
        for link in page.query_selector_all("a, button"):
            _check_deadline(deadline, "finding the plain-text link")
            try:
                if "plain" in link.inner_text().lower():
                    link.click()
                    clicked = True
                    break
            except Exception:
                continue

    if not clicked:
        return None

    page.wait_for_timeout(settings.laserfiche_report_page_wait_ms)

    all_content, incomplete = _collect_pages(page, page.inner_text("body"), deadline)
    with _text_parse_time_limit():
        parsed = _parse_report_text(_strip_ui_chrome(all_content))
    if incomplete:
        parsed["pfas6"], parsed["hold_reason"] = None, incomplete
    return parsed


def _parse_report_text(content: str) -> dict:
    """Parse already-extracted plain-text content from a Laserfiche PFAS report.

    Pure function — no I/O, no browser. Takes the post-UI-chrome-stripped
    plain-text content and returns the parsed result dict that
    _process_document expects.

    Splitting this out from _parse_report enables dry-run testing of the
    parser against saved text dumps (see scripts/parse_laserfiche_text.py)
    without spinning up Playwright or hitting Laserfiche.
    """
    results = {
        "pfas6": None,
        "pass_fail": None,
        "sample_date": None,
        "sample_address": None,
        "compounds": {},
        "j_qualifier_present": False,
        "hold_reason": None,
    }

    # Detect form type up-front. The MassDEP DW Program form has a different
    # row layout (CAS-anchored, MRL concatenated to value) than the standard
    # Barnstable lab format, so PFAS6 and compound extraction both need
    # form-aware paths.
    is_dw_program = bool(
        re.search(r"Drinking Water Program|PWS INFORMATION", content, re.IGNORECASE)
    )

    # Extract all 18 compounds
    for short_name, long_name, _in_pfas6 in PFAS_COMPOUNDS:
        value = _extract_compound_value(
            content, short_name, long_name, is_dw_program=is_dw_program
        )
        results["compounds"][short_name] = value

    layout = layout_compounds(content)
    if layout is not None:
        results["compounds"] = layout

    # D-10: the total is the one the lab printed, never our own sum. Anything
    # unclear comes back as None with a reason, and is held for hand entry.
    total, hold_reason = certified_total(content)
    if total is not None and contradicts_nd(total, results["compounds"]):
        total, hold_reason = None, HOLD_ND_CONTRADICTED
    results["pfas6"], results["hold_reason"] = total, hold_reason
    # D-10: the J flag now means "ND total with trace PFAS6 amounts", the case the
    # map's popup note describes (MassDEP forms print J in a column we don't read,
    # so it is taken from the values themselves).
    results["j_qualifier_present"] = trace_below_limit(total, results["compounds"])

    # Pass/fail
    content_lower = content.lower()
    if "does not meet" in content_lower:
        results["pass_fail"] = "FAIL"
    elif "suitable for drinking" in content_lower:
        results["pass_fail"] = "PASS"
    elif results["pfas6"] is not None:
        results["pass_fail"] = "FAIL" if results["pfas6"] > MCL else "PASS"
    else:
        results["pass_fail"] = "UNKNOWN"

    # Address — cleaned of UI chrome (is_dw_program already computed above)
    if is_dw_program:
        # Primary: column-header-anchored line extraction.
        # The DW Program form has a unique header row "MassDEP Location Name
        # Sample Information Date Collected Collected By" with the address
        # rendered on the next line in a stable shape:
        #     "<ADDRESS>[, Nantucket[, m/p: <M> <P>]][ <COLLECTOR>]<DATE>(F)inished..."
        # where <COLLECTOR> is 2-3 uppercase initials (BG/MT/SP/DP/KM) or the
        # literal word "Customer", sometimes jammed against the date with no
        # space. Peel each layer off.
        #
        # This path catches variants the regex below misses: addresses with
        # apostrophes (Lover's Lane), addresses MassDEP truncated to no street
        # suffix (Hummock Pond), and jammed collector+date forms (Rd.BG…,
        # Road DP07/…) where the existing anchor's whitespace requirement fails.
        header_match = re.search(
            r"MassDEP\s+Location\s+Name\s+Sample\s+Information\s+Date\s+Collected"
            r"\s+Collected\s+By\s*\n([^\n]+)",
            content,
        )
        if header_match:
            line = header_match.group(1).strip()
            # Defensive: drop everything from "(F)inished" onward (next column).
            line = re.sub(r"\(F\)inished.*$", "", line).strip()
            # Strip date + optional collector token directly preceding it.
            # Case-sensitive on the initials class so we don't accidentally
            # consume a street suffix like "Rd"/"Ln".
            line = re.sub(
                r"\s*(?:[A-Z]{2,3}|\s+Customer)?\s*\d{1,2}/\d{1,2}/\d{4}.*$",
                "",
                line,
            ).strip()
            # Strip ", m/p: <map> <parcel>" admin metadata if present.
            line = re.sub(r",\s*m/p:?.*$", "", line, flags=re.I).strip()
            # Strip trailing ", Nantucket".
            line = re.sub(r",?\s*Nantucket\s*$", "", line, flags=re.I).strip()
            # Strip trailing punctuation noise.
            line = line.rstrip(",.").strip()
            if line:
                results["sample_address"] = line

        # Fallback: original DW Program regex. Retained for defensiveness if
        # the column-header anchor is absent or text-damaged. Strict in shape;
        # requires a recognized street suffix and explicit Nantucket-or-
        # state-code-and-date anchor.
        if not results["sample_address"]:
            addr_matches = re.findall(
                r"(\d+[A-Za-z]?\s+[A-Za-z][A-Za-z\s]{2,30}"
                r"(?:Rd|Road|St|Street|Ave|Avenue|Ln|Lane|Dr|Drive|"
                r"Way|Blvd|Ct|Court|Pl|Place|Cir|Circle|Ter|Terrace|"
                r"Path|Trail|Trl|Highway|Hwy|Pike)\.?)"
                r"(?:,?\s*Nantucket|\s+[A-Z]{2}\s+\d{2}/\d{2}/\d{4})",
                content,
                re.IGNORECASE,
            )
            if addr_matches:
                results["sample_address"] = addr_matches[-1].strip().rstrip(".")

    # Standard Barnstable County / Pace lab format — also used as fallback
    # when the DW Program path found nothing.
    if not results["sample_address"]:
        addr_match = re.search(
            r"Collection Address[:\s]+([^,]+,\s*Nantucket)[^\n]*", content
        )
        if addr_match:
            addr = addr_match.group(1).strip()
            addr = re.sub(r",?\s*$", "", addr)
            results["sample_address"] = addr
    if not results["sample_address"]:
        addr_match = re.search(
            r"(\d+\s+[A-Za-z][^,]+,\s*Nantucket)\s*[A-Z]{2}\d{2}/", content
        )
        if addr_match:
            results["sample_address"] = addr_match.group(1).strip()

    # Sample date
    date_match = re.search(r"Sampled[:\s]*([\d/]+)", content)
    if not date_match:
        # DW Program forms render the date inline with the location row as
        # "<address>, Nantucket, MA <COLLECTOR_INITIALS><MM/DD/YYYY>" (e.g.
        # "Nantucket, MA KM02/06/2024"). Allow an optional comma after
        # Nantucket and 0-3 trailing capital letters between the state code
        # and the date for collector initials.
        date_match = re.search(
            r"Nantucket,?\s*[A-Z]{2}\s*[A-Z]{0,3}(\d{2}/\d{2}/\d{4})", content
        )
    if date_match:
        results["sample_date"] = date_match.group(1)

    return results


# =============================================================================
# Date parsing helpers
# =============================================================================

def _parse_sample_date_from_filename(filename: str) -> Optional[str]:
    """Extract YYYYMMDD from filename like PFAS_Sampling_20251028."""
    m = re.search(r"(\d{8})$", filename)
    if m:
        try:
            datetime.strptime(m.group(1), "%Y%m%d")
            return m.group(1)
        except ValueError:
            pass
    return None


def _parse_date(raw: str) -> Optional[datetime]:
    """Parse date string in various formats."""
    for fmt in ("%Y%m%d", "%m/%d/%Y", "%m/%d/%y", "%Y-%m-%d"):
        try:
            return datetime.strptime(raw.strip(), fmt)
        except ValueError:
            continue
    return None


# =============================================================================
# Main scraper
# =============================================================================

# Max time a run may go without progress before the reaper declares it dead.
# A live run heartbeats every parcel (minutes apart); only a dead process
# (deploy restart, container kill, internal hang) goes silent this long.
# Judged on SILENCE, not total runtime, so a legitimately long full-island
# run is never reaped as long as it keeps heartbeating.
REAPER_NO_PROGRESS_HOURS = 3


def reap_stale_runs(source: str = "laserfiche") -> int:
    """Mark abandoned 'running' rows as 'error'.

    A run is abandoned if its last-known-alive time (last_progress_at, or
    started_at when the heartbeat is NULL — e.g. rows predating the heartbeat
    column) is older than REAPER_NO_PROGRESS_HOURS. Such a process died without
    reaching the finalize block (deploy restart, container kill, or hang).

    Silent by design: logs and marks 'error'; sends no alert. Returns the
    number of rows reaped. Safe to call repeatedly (idempotent — once a row is
    'error' it no longer matches the 'running' filter).
    """
    from sqlalchemy import func as _func

    cutoff = datetime.utcnow() - timedelta(hours=REAPER_NO_PROGRESS_HOURS)
    reaped = 0
    with SessionLocal() as db:
        stale = (
            db.query(ScrapeRun)
            .filter(
                ScrapeRun.source == source,
                ScrapeRun.status == "running",
                _func.coalesce(ScrapeRun.last_progress_at, ScrapeRun.started_at) < cutoff,
            )
            .all()
        )
        for run in stale:
            last_alive = run.last_progress_at or run.started_at
            run.status = "error"
            run.completed_at = datetime.utcnow()
            run.error_message = (
                f"reaped: no terminal status — process died "
                f"(deploy restart or hang). last alive {last_alive} "
                f"(> {REAPER_NO_PROGRESS_HOURS}h before reap)."
            )
            reaped += 1
            logger.warning(
                "Reaped stale %s run %s (last alive %s)",
                source, run.id, last_alive,
            )
        db.commit()
    return reaped


def run_laserfiche_scraper(
    headless: bool = True,
    map_filter: Optional[str] = None,
    catchup: bool = False,
) -> dict:
    """Run the full Laserfiche scraper.

    Args:
        headless: Run browser in headless mode.
        map_filter: If set, only scrape this map number (e.g. "21" for testing).
        catchup: one-off catch-up run, started outside the schedule. The run
            is recorded as catchup; results are not labelled by it (the
            older-report label depends on sample age, see older_report_label).

    Returns:
        Summary dict with run stats.
   """
    # Reclaim any abandoned 'running' rows from prior runs that died without
    # finalizing (deploy restart, container kill, hang) before starting a new run.
    reap_stale_runs("laserfiche")
    reset_block_state()

    # Create scrape run record (short-lived session)
    with SessionLocal() as db:
        run = ScrapeRun(
            source="laserfiche",
            status="running",
            last_progress_at=datetime.utcnow(),
            catchup=catchup,
        )
        db.add(run)
        db.commit()
        db.refresh(run)
        run_id = str(run.id)
        
    def _heartbeat():
        """Bump last_progress_at so the reaper can tell this run is alive.
        Best-effort: a heartbeat failure must never abort a scrape."""
        try:
            with SessionLocal() as hb_db:
                hb_run = hb_db.query(ScrapeRun).get(run_id)
                if hb_run:
                    hb_run.last_progress_at = datetime.utcnow()
                    hb_db.commit()
        except Exception:
            logger.debug("heartbeat update failed (non-fatal)", exc_info=True)

    stats = {
        "new_docs_found": 0,
        "new_docs_parsed": 0,
        "parse_errors": 0,
        "skipped_seen": 0,
        "errors": [],
        "failed_folders": [],
        "short_folders": [],
        "held_reports": 0,
        "catchup": catchup,
    }

    final_status = "success"
    error_message = None

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=headless)
            page = browser.new_page(viewport={
                "width": settings.laserfiche_viewport_width,
                "height": settings.laserfiche_viewport_height,
            })
            page.set_default_timeout(30000)

            # Navigate to root: Property Files
            logger.info("Navigating to root folder %s", settings.laserfiche_root_folder_id)
            if not _navigate_and_wait(
                page, settings.laserfiche_root_folder_id, "root", stats["failed_folders"]
            ):
                raise RuntimeError("Failed to navigate to root folder")

            # D-13: search-based discovery by default; the folder walk is the fallback.
            if settings.laserfiche_discovery == "search":
                logger.info("Discovery: portal search")
                _discover_by_search(page, stats, map_filter, _heartbeat)
            elif settings.laserfiche_discovery == "folders":
                logger.info("Discovery: folder walk")
                _discover_by_folders(page, stats, map_filter, _heartbeat)
            else:
                raise RuntimeError(f"Unknown LASERFICHE_DISCOVERY {settings.laserfiche_discovery!r}")

            browser.close()

    except Exception as e:
        logger.error("Scraper run failed: %s", e, exc_info=True)
        final_status = "error"
        error_message = str(e)[:2000]

    if final_status == "success":
        final_status, error_message = _final_status(stats, map_filter)
        if final_status == "degraded":
            logger.error("Run degraded: %s", error_message)

    if stats["failed_folders"]:
        logger.error(
            "%d folder(s) could not be opened after retries: %s",
            len(stats["failed_folders"]),
            ", ".join(f"{f['name']} ({f['id']})" for f in stats["failed_folders"][:50]),
        )

    # Finalize scrape run record (fresh session)
    with SessionLocal() as db:
        run = db.query(ScrapeRun).get(run_id)
        if run:
            run.status = final_status
            run.error_message = error_message
            run.completed_at = datetime.utcnow()
            run.new_docs_found = stats["new_docs_found"]
            run.new_docs_parsed = stats["new_docs_parsed"]
            run.parse_errors = stats["parse_errors"]
            db.commit()

    # D-10: tell the operator about held reports, however the run ended
    try:
        with SessionLocal() as db:
            send_held_alert(db)
    except Exception:
        logger.exception("Held-report alert failed (reports are listed in /admin)")

    # Send notifications if the run succeeded and found new results
    if final_status in NOTIFIABLE_RUN_STATUSES and stats["new_docs_parsed"] > 0:
        try:
            from app.notifications.engine import run_notifications
            with SessionLocal() as db:
                notif_summary = run_notifications(run_id, db)
                logger.info("Notifications: %s", notif_summary)
        except Exception:
            logger.exception("Notification dispatch failed (scrape data is safe)")

    return {
        "run_id": run_id,
        "status": final_status,
        "new_docs_found": stats["new_docs_found"],
        "new_docs_parsed": stats["new_docs_parsed"],
        "parse_errors": stats["parse_errors"],
        "held_reports": stats["held_reports"],
        "skipped_seen": stats["skipped_seen"],
        "errors": stats["errors"],
        "failed_folders": stats["failed_folders"],
        "short_folders": stats["short_folders"],
    }


def _discover_by_folders(page: Page, stats: dict, map_filter: Optional[str], heartbeat) -> None:
    """The fallback (LASERFICHE_DISCOVERY=folders): walk Maps / map / parcel / Well / Reports / year."""
    # Get map group folders (Maps 01-09, Maps 10-19, ..., Maps 90-99)
    root_links = _list_folder(page, "root", stats)
    map_groups = [
        l for l in root_links
        if l["type"] == "folder" and re.match(r"Maps?\s+\d", l["name"], re.IGNORECASE)
    ]
    logger.info("Found %d map group folders", len(map_groups))

    for group in map_groups:
        logger.info("Entering map group: %s", group["name"])
        if not _navigate_and_wait(page, group["id"], group["name"], stats["failed_folders"]):
            continue

        # Get individual map folders within this group
        group_links = _list_folder(page, group["name"], stats)
        map_folders = [l for l in group_links if l["type"] == "folder"]
        logger.info("  %s contains %d map folders", group["name"], len(map_folders))

        for map_folder in map_folders:
            # Extract map number from folder name (e.g. "Map 21" → "21")
            map_match = re.search(r"(\d+)", map_folder["name"])
            if not map_match:
                continue
            map_number = map_match.group(1)

            # Apply map filter for testing
            if map_filter and map_number != map_filter:
                continue

            logger.info("  Scanning Map %s (%s)", map_number, map_folder["name"])
            if not _navigate_and_wait(
                page, map_folder["id"], map_folder["name"], stats["failed_folders"]
            ):
                continue

            # Get all parcel folders within this map
            parcel_links = _list_folder(page, map_folder["name"], stats)
            parcel_folders = [l for l in parcel_links if l["type"] == "folder"]
            logger.info("    Map %s: %d parcel folders", map_number, len(parcel_folders))

            for parcel_folder in parcel_folders:
                heartbeat()
                _process_parcel(
                    page, stats,
                    map_number=map_number,
                    parcel_name=parcel_folder["name"],
                    parcel_folder_id=parcel_folder["id"],
                )


def _process_parcel(
    page: Page,
    stats: dict,
    map_number: str,
    parcel_name: str,
    parcel_folder_id: str,
):
    """Process a single parcel folder: navigate to Well/Reports/year and find PFAS docs."""
    if not _navigate_and_wait(page, parcel_folder_id, parcel_name, stats["failed_folders"]):
        return

    prop_links = _list_folder(page, parcel_name, stats)
    well_folders = [
        l for l in prop_links
        if l["type"] == "folder" and l["name"].lower() in ("well", "wells")
    ]

    if not well_folders:
        return

    if not _navigate_and_wait(
        page, well_folders[0]["id"], f"{parcel_name}/Well", stats["failed_folders"]
    ):
        return

    well_links = _list_folder(page, f"{parcel_name}/Well", stats)
    reports_folders = [
        l for l in well_links
        if l["type"] == "folder" and "report" in l["name"].lower()
    ]

    if not reports_folders:
        return

    if not _navigate_and_wait(
        page, reports_folders[0]["id"], f"{parcel_name}/Reports", stats["failed_folders"]
    ):
        return

    reports_links = _list_folder(page, f"{parcel_name}/Reports", stats)
    year_folders = [l for l in reports_links if l["type"] == "folder"]

    for year_folder in year_folders:
        if not _navigate_and_wait(
            page, year_folder["id"], f"{parcel_name}/{year_folder['name']}", stats["failed_folders"]
        ):
            continue

        year_links = _list_folder(page, f"{parcel_name}/{year_folder['name']}", stats)
        pfas_docs = [
            l for l in year_links
            if l["type"] == "document"
            and l["name"].upper().startswith(LASERFICHE_FOLDER_WALK_PREFIXES)
        ]

        for doc in pfas_docs:
            _process_document(page, stats, doc, map_number, parcel_name)


def _process_document(
    page: Page,
    stats: dict,
    doc: dict,
    map_number: str,
    parcel_name: str,
):
    """Check and parse a single PFAS document. Uses a fresh DB session."""
    doc_id = doc["id"]

    # Check if already seen (fresh session)
    with SessionLocal() as db:
        existing = db.query(SeenDocument).filter_by(doc_key=doc_id).first()
        if existing:
            stats["skipped_seen"] += 1
            logger.debug("      SKIP (seen): %s (doc_id=%s)", doc["name"], doc_id)
            return

        # Record in seen_documents BEFORE parsing (per PRD 4.2)
        seen = SeenDocument(
            doc_key=doc_id,
            source="laserfiche",
            parse_status="pending",
        )
        db.add(seen)
        db.commit()

    logger.info("      NEW: %s (doc_id=%s)", doc["name"], doc_id)
    stats["new_docs_found"] += 1

    # Parse parcel folder name into (actual_map, parcel). Handles integer
    # maps ("21 80") and Nantucket sub-maps ("59.4 140"). Multi-parcel
    # folder names are preserved; api.py resolves them at display time.
    actual_map_number, parcel_number = _parse_parcel_folder_name(map_number, parcel_name)

    # Parse sample date from filename (authoritative)
    date_str = _parse_sample_date_from_filename(doc["name"])

    # Parse the report
    try:
        parsed = _parse_report(page, doc_id)
        if parsed is None:
            raise ValueError("Could not open plain-text mode")

        # D-10: no certified total, no published result
        if parsed["pfas6"] is None:
            _hold(stats, doc_id, parsed["hold_reason"], actual_map_number, parcel_number, date_str, parsed)
            return

        # Determine sample date
        sample_date = None
        if date_str:
            sample_date = _parse_date(date_str)
        elif parsed.get("sample_date"):
            sample_date = _parse_date(parsed["sample_date"])

        # No date in the file name or the report text: a result without a date
        # can't be ordered or labelled, so hold it for hand entry (PRD 4.2).
        if sample_date is None:
            _hold(stats, doc_id, "no sample date in the file name or the report",
                  actual_map_number, parcel_number, date_str, parsed)
            return

        # A future or implausibly old date is a typo (a name ending _30360714
        # for 2026-07-14): hold it for hand entry rather than publish it.
        date_problem = sample_date_problem(sample_date.date())
        if date_problem:
            _hold(stats, doc_id, date_problem, actual_map_number, parcel_number, date_str, parsed)
            return

        # Extract street name
        street_name = _extract_street_name(parsed.get("sample_address"))

        # Compounds → Decimal
        def to_dec(val):
            if val is None:
                return None
            if val == 0:
                return None  # ND = null in DB
            return Decimal(str(val))

        pfas6_sum = Decimal(str(parsed["pfas6"]))

        result_status = classify_result_status(float(pfas6_sum))

        # Geo resolution
        geo = resolve_location(actual_map_number, parcel_number)
        neighborhood = geo["neighborhood"] if geo else FALLBACK_NEIGHBORHOOD

        compounds = parsed.get("compounds", {})
        result = PfasResult(
            laserfiche_doc_id=int(doc_id),
            map_number=actual_map_number,
            parcel_number=parcel_number,
            neighborhood=neighborhood,
            street_name=street_name,
            sample_date=sample_date.date() if sample_date else None,
            pfos=to_dec(compounds.get("PFOS")),
            pfoa=to_dec(compounds.get("PFOA")),
            pfhxs=to_dec(compounds.get("PFHxS")),
            pfna=to_dec(compounds.get("PFNA")),
            pfhpa=to_dec(compounds.get("PFHpA")),
            pfda=to_dec(compounds.get("PFDA")),
            pfas6_sum=pfas6_sum,
            j_qualifier_present=parsed.get("j_qualifier_present", False),
            pass_fail=parsed.get("pass_fail", "UNKNOWN"),
            result_status=result_status,
        )

        # Save result (fresh session)
        with SessionLocal() as db:
            db.add(result)
            seen = db.query(SeenDocument).filter_by(doc_key=doc_id).first()
            if seen:
                seen.parse_status = "success"
            db.commit()

        stats["new_docs_parsed"] += 1
        logger.info(
            "      Parsed: PFAS6=%.1f status=%s neighborhood=%s",
            float(pfas6_sum), result_status, neighborhood,
        )

    except ReportTimeLimit as e:
        # D-13 backstop: an odd document must not stall the run. Hold it.
        logger.error("      Time limit on doc %s: %s", doc_id, e)
        stats["errors"].append({"doc_id": doc_id, "error": str(e)})
        _hold(stats, doc_id, str(e), actual_map_number, parcel_number, date_str, {})

    except ReportBlocked:
        # Not the report's fault: forget it so the next run reads it again.
        logger.error("      Bot check on doc %s; will retry next run", doc_id)
        with SessionLocal() as db:
            db.query(SeenDocument).filter_by(doc_key=doc_id).delete()
            db.commit()
        stats["parse_errors"] += 1
        stats["errors"].append({"doc_id": doc_id, "error": "bot check"})
        # Coverage is incomplete: the run ends "degraded" and alerts (D-2)
        stats["failed_folders"].append({"name": f"report {doc_id} (bot check)", "id": doc_id})

    except Exception as e:
        logger.error("      Parse error for doc %s: %s", doc_id, e, exc_info=True)
        stats["parse_errors"] += 1
        stats["errors"].append({"doc_id": doc_id, "error": str(e)})
        _hold(stats, doc_id, f"report could not be read ({type(e).__name__})",
              actual_map_number, parcel_number, date_str, {})


def _hold(stats, doc_id, reason, map_number, parcel_number, date_str, parsed):
    """Record a report for hand entry in /admin instead of publishing it."""
    sample_date = _parse_date(date_str or parsed.get("sample_date") or "")
    with SessionLocal() as db:
        hold_report(
            db, doc_id, reason,
            map_number=map_number,
            parcel_number=parcel_number,
            sample_date=sample_date.date().isoformat() if sample_date else None,
            street_name=_extract_street_name(parsed.get("sample_address")),
        )
    stats["held_reports"] = stats.get("held_reports", 0) + 1
    logger.warning("      HELD for hand entry: doc %s (%s)", doc_id, reason)
