"""Admin interface — password-protected dashboard for operator."""

import hashlib
import logging
import math
import re
import secrets
import threading
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from urllib.parse import urlencode

from fastapi import APIRouter, Depends, Form, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import func
from sqlalchemy.orm import Session

from app import environment
from app.config import (
    ABOVE_LIMIT_LABEL,
    DISCREPANCY_ACCEPTED_KEY_PREFIX,
    DISCREPANCY_TOLERANCE_PPT,
    GEOCODE_LAT_RANGE,
    GEOCODE_LNG_RANGE,
    MCL,
    PARSE_STATUS_DISMISSED,
    EARLIEST_PLAUSIBLE_SAMPLE_DATE,
    FEEDBACK_TOPICS,
    classify_result_status,
    sample_date_problem,
    settings,
)
from app.database import SessionLocal, get_db
from app.geo.street_names import street_from_address
from app.held_reports import dismiss_held, list_held, parse_total, preview_held, publish_held
from app.models.feedback import Feedback
from app.models.results import PfasResult, SourceDiscoveryResult
from app.models.scraper import ScrapeRun, SeenDocument
from app.models.users import Subscription, User
from app.scrapers.report_totals import reportable_sum

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/admin", tags=["admin"])
templates = Jinja2Templates(directory="app/templates")
templates.env.globals["above_limit_label"] = ABOVE_LIMIT_LABEL
environment.register(templates)

# Simple session store: token -> expiry timestamp
_sessions: dict[str, datetime] = {}
_SESSION_COOKIE = "ackuifer_admin"
_SESSION_MAX_AGE = 8 * 60 * 60  # 8 hours


def _is_authenticated(request: Request) -> bool:
    """Check if the request has a valid admin session cookie."""
    token = request.cookies.get(_SESSION_COOKIE)
    if not token:
        return False
    expiry = _sessions.get(token)
    if not expiry:
        return False
    if datetime.now(timezone.utc) > expiry:
        _sessions.pop(token, None)
        return False
    return True


def _require_auth(request: Request):
    """Dependency that redirects to login if not authenticated."""
    if not _is_authenticated(request):
        return None
    return True


# --- Outcome messages (F-6) ---
# Every admin action redirects to /admin?msg=<code>[&ref=<id>]#<section>, and the
# page shows the matching sentence at the top. Only these codes are shown, and
# ref (a record or report ID, or a source name) must look like one.
MESSAGES = {
    "held-published": ("ok", "Report {ref} published. It goes out in digests after the next crawl that finds new reports."),
    "held-dismissed": ("ok", "Report {ref} dismissed. Nothing was published."),
    "held-invalid": ("error", "Not saved: the total must be ND or a number, and the date a real date."),
    "held-future-date": ("error", "Not saved: the sample date is after today."),
    "held-old-date": ("error", f"Not saved: the sample date is before {EARLIEST_PLAUSIBLE_SAMPLE_DATE:%b %-d, %Y}."),
    "held-unconfirmed": ("error", "Not saved: review the values, then press Publish on the review page."),
    "held-not-held": ("error", "Not saved: report {ref} is no longer waiting, or already has a result."),
    "error-retry": ("ok", "Report {ref} will be read again on the next crawl."),
    "error-dismissed": ("ok", "Parse error for report {ref} dismissed."),
    "error-gone": ("error", "Not changed: that parse error is no longer in the queue."),
    "geocode-resolved": ("ok", "Location saved for MassDEP record {ref}. It is now on the public map, and goes in the next digest if never emailed."),
    "geocode-invalid": ("error", "Not saved: latitude and longitude must be numbers on Nantucket "
                                 "(latitude about 41.2 to 41.45, longitude about -70.35 to -69.9)."),
    "override-saved": ("ok", "Report {ref}: total saved and status recomputed. No email was sent."),
    "override-invalid": ("error", "Not saved: the total must be a number, 0 or more."),
    "discrepancy-accepted": ("ok", "Report {ref}: stored total kept and marked checked. "
                                   "It comes back only if the total or the compounds change."),
    "hidden": ("ok", "Record {ref} hidden from the public map and table."),
    "already-hidden": ("ok", "Record {ref} was already hidden. Nothing changed."),
    "unhidden": ("ok", "Record {ref} is public again. If it was never emailed, it goes in the next digest."),
    "already-visible": ("ok", "Record {ref} was already public. Nothing changed."),
    "not-found": ("error", "Not changed: no record {ref} for that source."),
    "bad-id": ("error", "Not changed: that is not a valid record ID for that source."),
    "run-started": ("ok", "{ref} crawl started. Refresh in a few minutes to see it under Status."),
    "run-busy": ("error", "{ref} crawl is already running. Nothing new was started."),
    "config-saved": ("ok", "Content saved. The site shows it at once."),
    "feedback-deleted": ("ok", "Feedback #{ref} deleted."),
    "feedback-gone": ("error", "Not changed: that feedback is no longer there."),
}
_REF_RE = re.compile(r"^[A-Za-z0-9. \-]{1,64}$")
# Sections a redirect may return to (the hide form is posted from several).
_ANCHORS = {"todo", "status", "records", "subscribers", "settings", "held-reports", "parse-errors",
            "geocode-queue", "discrepancy-queue", "hidden-records", "hide-unhide", "editable-content",
            "feedback"}


def _done(code: str, anchor: str, ref="") -> RedirectResponse:
    """Redirect back to the dashboard section with an outcome message."""
    params = {"msg": code}
    if ref and _REF_RE.match(str(ref)):
        params["ref"] = str(ref)
    if anchor not in _ANCHORS:
        anchor = "todo"
    return RedirectResponse(url=f"/admin?{urlencode(params)}#{anchor}", status_code=303)


def _message(code: str, ref: str):
    """(kind, text) for the banner, or None for an unknown code."""
    if code not in MESSAGES:
        return None
    kind, text = MESSAGES[code]
    ref = ref if _REF_RE.match(ref or "") else ""
    return kind, text.format(ref=ref).replace("  ", " ").strip()


def _accepted_discrepancies(db) -> dict:
    """{record id: "<stored total>|<component sum>"} the operator accepted as is."""
    from app.models.site_config import SiteConfig
    rows = db.query(SiteConfig).filter(SiteConfig.key.startswith(DISCREPANCY_ACCEPTED_KEY_PREFIX)).all()
    return {r.key[len(DISCREPANCY_ACCEPTED_KEY_PREFIX):]: r.value for r in rows}


def _discrepancy_signature(total, comp_sum) -> str:
    return f"{Decimal(str(total)).normalize():f}|{Decimal(str(comp_sum)).normalize():f}"


def _find_result(db, source: str, result_id: str):
    """(record, error code): the record for this source and ID, or why there is none."""
    result_id = (result_id or "").strip()
    try:
        if source == "laserfiche":
            key = uuid.UUID(result_id)
            model = PfasResult
        elif source == "massdep":
            key = int(result_id)
            model = SourceDiscoveryResult
        else:
            return None, "bad-id"
    except ValueError:
        return None, "bad-id"
    record = db.query(model).filter(model.id == key).first()
    return record, (None if record else "not-found")


# --- Login / Logout ---

@router.get("/login", response_class=HTMLResponse)
def admin_login_form(request: Request, error: str = Query("")):
    if _is_authenticated(request):
        return RedirectResponse(url="/admin", status_code=303)
    return templates.TemplateResponse("admin_login.html", {
        "request": request,
        "error": error,
    })


@router.post("/login")
def admin_login(request: Request, password: str = Form(...)):
    if not secrets.compare_digest(password, settings.admin_password):
        return RedirectResponse(url="/admin/login?error=Invalid+password", status_code=303)

    token = secrets.token_urlsafe(32)
    _sessions[token] = datetime.now(timezone.utc) + timedelta(seconds=_SESSION_MAX_AGE)

    response = RedirectResponse(url="/admin", status_code=303)
    response.set_cookie(
        key=_SESSION_COOKIE,
        value=token,
        max_age=_SESSION_MAX_AGE,
        httponly=True,
        samesite="lax",
    )
    return response


@router.get("/logout")
def admin_logout(request: Request):
    token = request.cookies.get(_SESSION_COOKIE)
    if token:
        _sessions.pop(token, None)
    response = RedirectResponse(url="/admin/login", status_code=303)
    response.delete_cookie(_SESSION_COOKIE)
    return response


# --- Dashboard ---

@router.get("", response_class=HTMLResponse)
def admin_dashboard(request: Request, db: Session = Depends(get_db)):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)

    now = datetime.now(timezone.utc)

    # --- Scraper status (shared logic: see app/monitoring/health.py) ---
    # Both this dashboard and the independent monitor cron call the SAME
    # functions, so the page-load path and the scheduled path can never drift,
    # and they share one durable cooldown so they cannot double-send.
    from app.monitoring.health import check_and_alert, compute_scraper_status

    lf_status = compute_scraper_status(db, "laserfiche", now=now)
    sd_status = compute_scraper_status(db, "massdep", now=now)

    # --- Dead man's switch email (durable, cross-process dedup) ---
    check_and_alert(db, {"laserfiche": lf_status, "massdep": sd_status}, now=now)

    # --- Parse error queue ---
    lf_errors = (
        db.query(SeenDocument)
        .filter(SeenDocument.source == "laserfiche", SeenDocument.parse_status == "error")
        .order_by(SeenDocument.discovered_at.desc())
        .all()
    )
    sd_errors = (
        db.query(SeenDocument)
        .filter(SeenDocument.source == "massdep", SeenDocument.parse_status == "error")
        .order_by(SeenDocument.discovered_at.desc())
        .all()
    )

    # --- Geocode review queue (hidden records are excluded, so Hide clears an item) ---
    geocode_queue = (
        db.query(SourceDiscoveryResult)
        .filter(
            SourceDiscoveryResult.geocode_review_needed.is_(True),
            SourceDiscoveryResult.hidden == False,  # noqa: E712
        )
        .order_by(SourceDiscoveryResult.sample_location)
        .all()
    )

    # --- PFAS6 discrepancy review queue (query-time; no migration) ---
    # Lab-math class: stored pfas6_sum (the lab's certified total) disagrees
    # with the six component columns, added as the lab does (D-10: only values
    # at or above the reporting limit), by more than tolerance.
    # Hidden records are excluded, so the HIDE action removes the row; so are
    # rows the operator accepted as is, until their values change (F-6).
    _component_cols = ("pfos", "pfoa", "pfhxs", "pfna", "pfhpa", "pfda")
    _tol = Decimal(str(DISCREPANCY_TOLERANCE_PPT))
    _accepted = _accepted_discrepancies(db)
    _disc_candidates = (
        db.query(PfasResult)
        .filter(
            PfasResult.pfas6_sum.isnot(None),
            PfasResult.pfas6_sum > 0,
            PfasResult.hidden == False,  # noqa: E712
        )
        .all()
    )
    discrepancy_queue = []
    for _r in _disc_candidates:
        _comp_sum = reportable_sum(getattr(_r, _c) for _c in _component_cols)
        _diff = _r.pfas6_sum - _comp_sum
        if abs(_diff) > _tol and _accepted.get(str(_r.id)) != _discrepancy_signature(_r.pfas6_sum, _comp_sum):
            discrepancy_queue.append({"r": _r, "comp_sum": _comp_sum, "diff": _diff})
    discrepancy_queue.sort(key=lambda d: abs(d["diff"]), reverse=True)

    # --- Subscriber summary ---
    total_confirmed = (
        db.query(func.count(User.id))
        .filter(User.confirmed_at.isnot(None), User.unsubscribed_at.is_(None))
        .scalar()
    )
    with_mobile = (
        db.query(func.count(User.id))
        .filter(
            User.confirmed_at.isnot(None),
            User.unsubscribed_at.is_(None),
            User.mobile.isnot(None),
        )
        .scalar()
    )
    hood_counts = (
        db.query(Subscription.neighborhood, func.count(Subscription.id))
        .join(User)
        .filter(User.confirmed_at.isnot(None), User.unsubscribed_at.is_(None))
        .group_by(Subscription.neighborhood)
        .order_by(func.count(Subscription.id).desc())
        .all()
    )

    # --- Editable content (site_config) ---
    from app.models.site_config import SiteConfig
    configs = db.query(SiteConfig).all()
    config_map = {c.key: c.value for c in configs}

    # --- Hidden records (F-6: listed with an Unhide button) ---
    hidden_lf = (
        db.query(PfasResult)
        .filter(PfasResult.hidden == True)  # noqa: E712
        .order_by(PfasResult.laserfiche_doc_id)
        .all()
    )
    hidden_sd = (
        db.query(SourceDiscoveryResult)
        .filter(SourceDiscoveryResult.hidden == True)  # noqa: E712
        .order_by(SourceDiscoveryResult.id)
        .all()
    )

    # --- F-1: feedback, newest first ---
    feedback = db.query(Feedback).order_by(Feedback.created_at.desc(), Feedback.id.desc()).all()

    held = list_held(db)
    todo_count = len(held) + len(discrepancy_queue) + len(geocode_queue) + len(lf_errors) + len(sd_errors)

    return templates.TemplateResponse("admin.html", {
        "request": request,
        "message": _message(request.query_params.get("msg", ""), request.query_params.get("ref", "")),
        "todo_count": todo_count,
        "hidden_lf": hidden_lf,
        "hidden_sd": hidden_sd,
        "lf_status": lf_status,
        "sd_status": sd_status,
        "lf_errors": lf_errors,
        "held_reports": held,
        "sd_errors": sd_errors,
        "geocode_queue": geocode_queue,
        "discrepancy_queue": discrepancy_queue,
        "discrepancy_tol": DISCREPANCY_TOLERANCE_PPT,
        "total_confirmed": total_confirmed,
        "with_mobile": with_mobile,
        "hood_counts": hood_counts,
        "feedback": feedback,
        "feedback_topics": FEEDBACK_TOPICS,
        "config_map": config_map,
        "deadmans_window": settings.deadmans_window_days,
    })


# --- Geocode review ---

def _coordinate(raw: str, low: float, high: float):
    try:
        value = float((raw or "").strip())
    except ValueError:
        return None
    return value if math.isfinite(value) and low <= value <= high else None


@router.post("/geocode-resolve", response_class=HTMLResponse)
def geocode_resolve(
    request: Request,
    result_id: str = Form(...),
    latitude: str = Form(""),
    longitude: str = Form(""),
    db: Session = Depends(get_db),
):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)

    result, problem = _find_result(db, "massdep", result_id)
    if problem:
        return _done(problem, "geocode-queue", result_id)
    lat = _coordinate(latitude, *GEOCODE_LAT_RANGE)
    lng = _coordinate(longitude, *GEOCODE_LNG_RANGE)
    if lat is None or lng is None:
        return _done("geocode-invalid", "geocode-queue")
    result.latitude = lat
    result.longitude = lng
    result.geocode_review_needed = False
    # Re-resolve neighborhood
    from app.geo.neighborhood import lookup_neighborhood
    result.neighborhood = lookup_neighborhood(lat, lng)
    db.commit()
    logger.info("Geocode resolved: SD result %d → (%s, %s) → %s",
                result.id, lat, lng, result.neighborhood)
    return _done("geocode-resolved", "geocode-queue", result.id)


# --- Parse error queue ---

@router.post("/parse-error")
def parse_error_action(
    request: Request,
    doc_key: str = Form(...),
    action: str = Form(...),
    db: Session = Depends(get_db),
):
    """Retry: forget the report so the next crawl reads it again. Dismiss: keep it out."""
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)
    row = db.query(SeenDocument).filter_by(doc_key=doc_key, parse_status="error").first()
    if row is None or action not in ("retry", "dismiss"):
        return _done("error-gone", "parse-errors")
    ref = doc_key if row.source == "laserfiche" else ""
    if action == "retry":
        db.delete(row)
        db.commit()
        logger.info("Parse error %s: will be read again on the next crawl", doc_key)
        return _done("error-retry", "parse-errors", ref)
    row.parse_status = PARSE_STATUS_DISMISSED
    db.commit()
    logger.info("Parse error %s dismissed", doc_key)
    return _done("error-dismissed", "parse-errors", ref)


# --- Hide / Unhide results ---

@router.post("/hide-result")
def hide_result(
    request: Request,
    result_id: str = Form(...),
    source: str = Form(...),
    redirect_anchor: str = Form("hide-unhide"),
    db: Session = Depends(get_db),
):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)

    record, problem = _find_result(db, source, result_id)
    if problem:
        return _done(problem, redirect_anchor, result_id)
    if record.hidden:
        return _done("already-hidden", redirect_anchor, record.id)
    record.hidden = True
    db.commit()
    logger.info("Hidden %s result %s", source, record.id)
    return _done("hidden", redirect_anchor, record.id)


@router.post("/unhide-result")
def unhide_result(
    request: Request,
    result_id: str = Form(...),
    source: str = Form(...),
    redirect_anchor: str = Form("hide-unhide"),
    db: Session = Depends(get_db),
):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)

    record, problem = _find_result(db, source, result_id)
    if problem:
        return _done(problem, redirect_anchor, result_id)
    if not record.hidden:
        return _done("already-visible", redirect_anchor, record.id)
    record.hidden = False
    db.commit()
    logger.info("Unhidden %s result %s", source, record.id)
    return _done("unhidden", redirect_anchor, record.id)


# --- PFAS6 override (discrepancy review) ---

@router.post("/override-pfas6")
def override_pfas6(
    request: Request,
    result_id: str = Form(...),
    new_value: str = Form(""),
    db: Session = Depends(get_db),
):
    """Set the stored pfas6_sum to an admin-verified value (from the PDF).

    Recomputes result_status via the same classifier the parser uses, and
    pass_fail from the MCL. Deliberately does NOT touch notified_at and does
    NOT enqueue any notification: admin corrections are silent.
    """
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)

    record, problem = _find_result(db, "laserfiche", result_id)
    if problem:
        return _done(problem, "discrepancy-queue", result_id)
    try:
        value = Decimal((new_value or "").strip())
    except InvalidOperation:
        value = None
    if value is None or not value.is_finite() or value < 0:
        return _done("override-invalid", "discrepancy-queue")
    old_sum, old_status = record.pfas6_sum, record.result_status
    record.pfas6_sum = value
    record.result_status = classify_result_status(float(value))
    record.pass_fail = "PASS" if value <= MCL else "FAIL"
    db.commit()
    logger.info(
        "PFAS6 override: doc %s pfas6 %s -> %s, status %s -> %s",
        record.laserfiche_doc_id, old_sum, value,
        old_status, record.result_status,
    )
    return _done("override-saved", "discrepancy-queue", record.laserfiche_doc_id)


@router.post("/discrepancy-accept")
def discrepancy_accept(request: Request, result_id: str = Form(...), db: Session = Depends(get_db)):
    """The stored total matches the PDF: keep it and take the row out of the queue.

    Remembers the stored total and the component sum, so the row comes back if
    either changes later. Changes nothing public.
    """
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)
    record, problem = _find_result(db, "laserfiche", result_id)
    if problem:
        return _done(problem, "discrepancy-queue", result_id)
    if record.pfas6_sum is None:
        return _done("not-found", "discrepancy-queue", record.laserfiche_doc_id)
    from app.models.site_config import SiteConfig
    comp_sum = reportable_sum(getattr(record, c) for c in ("pfos", "pfoa", "pfhxs", "pfna", "pfhpa", "pfda"))
    key = f"{DISCREPANCY_ACCEPTED_KEY_PREFIX}{record.id}"
    value = _discrepancy_signature(record.pfas6_sum, comp_sum)
    row = db.query(SiteConfig).filter(SiteConfig.key == key).first()
    if row:
        row.value, row.updated_at = value, datetime.now(timezone.utc)
    else:
        db.add(SiteConfig(key=key, value=value, updated_at=datetime.now(timezone.utc)))
    db.commit()
    logger.info("Discrepancy accepted as is: doc %s (%s)", record.laserfiche_doc_id, value)
    return _done("discrepancy-accepted", "discrepancy-queue", record.laserfiche_doc_id)


# --- Held reports: hand entry (D-10) ---

def _held_entry(total: str, sample_date: str):
    """(total, sample date, problem): problem is an outcome code when the entry can't be used."""
    value = parse_total(total)
    try:
        sampled = date.fromisoformat(sample_date) if sample_date else None
    except ValueError:
        sampled = None
    if value is None or (sample_date and sampled is None):
        return value, sampled, "invalid"
    if sampled and sampled > date.today():
        return value, sampled, "future-date"
    if sample_date_problem(sampled):
        return value, sampled, "old-date"
    return value, sampled, None


def _held_redirect(outcome: str, doc_id: str = ""):
    return _done(f"held-{outcome}", "held-reports", doc_id)


@router.post("/held/review", response_class=HTMLResponse)
def held_review(
    request: Request,
    doc_id: str = Form(...),
    total: str = Form(...),
    sample_date: str = Form(""),
    street_name: str = Form(""),
    trace: bool = Form(False),
    db: Session = Depends(get_db),
):
    """Show exactly what will be published before anything is saved."""
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)
    value, sampled, problem = _held_entry(total, sample_date)
    if problem:
        return _held_redirect(problem)
    preview = preview_held(db, doc_id, value, sampled, street_from_address(street_name), trace)
    if preview is None:
        return _held_redirect("not-held", doc_id)
    return templates.TemplateResponse("admin_held_confirm.html", {
        "request": request,
        "p": preview,
        "form": {"doc_id": doc_id, "total": total, "sample_date": sample_date,
                 "street_name": street_name, "trace": trace},
    })


@router.post("/held/publish")
def held_publish(
    request: Request,
    doc_id: str = Form(...),
    total: str = Form(...),
    sample_date: str = Form(""),
    street_name: str = Form(""),
    trace: bool = Form(False),
    confirmed: str = Form(""),
    db: Session = Depends(get_db),
):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)
    if confirmed != "yes":  # only the review page sends this
        return _held_redirect("unconfirmed")
    value, sampled, problem = _held_entry(total, sample_date)
    if problem:
        return _held_redirect(problem)
    if publish_held(db, doc_id, value, sampled, street_from_address(street_name), trace):
        return _held_redirect("published", doc_id)
    return _held_redirect("not-held", doc_id)


@router.post("/held/dismiss")
def held_dismiss(request: Request, doc_id: str = Form(...), db: Session = Depends(get_db)):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)
    if not dismiss_held(db, doc_id):
        return _held_redirect("not-held", doc_id)
    return _held_redirect("dismissed", doc_id)


# --- Manual scraper triggers ---

_SOURCE_NAMES = {"laserfiche": "Board of Health", "massdep": "MassDEP"}


def _trigger(db, source: str) -> RedirectResponse:
    running = (
        db.query(ScrapeRun)
        .filter(ScrapeRun.source == source, ScrapeRun.status == "running")
        .first()
    )
    if running:
        return _done("run-busy", "status", _SOURCE_NAMES[source])
    _run_scraper_background(source)
    return _done("run-started", "status", _SOURCE_NAMES[source])


@router.post("/run-laserfiche")
def run_laserfiche_trigger(request: Request, db: Session = Depends(get_db)):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)
    return _trigger(db, "laserfiche")


@router.post("/run-massdep")
def run_massdep_trigger(request: Request, db: Session = Depends(get_db)):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)
    return _trigger(db, "massdep")


def _run_scraper_background(source: str):
    """Launch a scraper in a background thread."""
    def _run():
        try:
            if source == "laserfiche":
                from app.scrapers.laserfiche import run_laserfiche_scraper
                run_laserfiche_scraper()
            else:
                from app.scrapers.massdep import run_massdep_scraper
                run_massdep_scraper()
        except Exception:
            logger.exception("Background %s scraper failed", source)

    thread = threading.Thread(target=_run, daemon=True, name=f"scraper-{source}")
    thread.start()
    logger.info("Started background %s scraper", source)


# --- Editable content save ---

@router.post("/save-config")
def save_config(request: Request, db: Session = Depends(get_db)):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)

    import asyncio
    # We need the form data; FastAPI Form() params are clunky for dynamic keys,
    # so we parse the raw form body.
    # Use a sync workaround to get form data.
    loop = asyncio.new_event_loop()
    form_data = loop.run_until_complete(request.form())
    loop.close()

    from app.models.site_config import SiteConfig
    from app.monitoring.health import is_reserved_config_key

    now = datetime.now(timezone.utc)
    for key, value in form_data.items():
        # Internal bookkeeping keys (e.g. deadmans dedup timestamps) share this
        # table but must never be editable via the operator content form.
        if is_reserved_config_key(key):
            logger.warning("Refused to overwrite reserved site_config key via form: %s", key)
            continue
        existing = db.query(SiteConfig).filter(SiteConfig.key == key).first()
        if existing:
            existing.value = str(value)
            existing.updated_at = now
        else:
            db.add(SiteConfig(key=key, value=str(value), updated_at=now))
    db.commit()

    return _done("config-saved", "editable-content")


# --- F-1: feedback ---

@router.post("/feedback/delete")
def feedback_delete(request: Request, feedback_id: str = Form(...), db: Session = Depends(get_db)):
    if not _is_authenticated(request):
        return RedirectResponse(url="/admin/login", status_code=303)
    row = db.get(Feedback, int(feedback_id)) if feedback_id.isdigit() else None
    if row is None:
        return _done("feedback-gone", "feedback")
    db.delete(row)
    db.commit()
    logger.info("Feedback #%s deleted", feedback_id)
    return _done("feedback-deleted", "feedback", feedback_id)
