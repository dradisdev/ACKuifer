"""Signup, confirmation, unsubscribe, and subscription management routes."""

import hashlib
import hmac
import logging
import re
from datetime import datetime, timezone
from typing import Optional

from fastapi import APIRouter, Depends, Form, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy.orm import Session

from app import analytics, environment
from app.config import (
    ABOVE_LIMIT_LABEL,
    ABOUT_PFAS_RESOURCES,
    FEEDBACK_PATH,
    IH_THRESHOLD,
    MCL,
    PRIVACY_LAST_UPDATED,
    PRIVACY_PATH,
    SIGNUP_EMAIL_MAX_PER_ADDRESS,
    SIGNUP_EMAIL_MAX_SITE_WIDE,
    SIGNUP_EMAIL_WINDOW_SECONDS,
    STATUS_COLORS,
    TERMS_ABOUT_DATA_ID,
    TERMS_LAST_UPDATED,
    TERMS_PATH,
    settings,
)
from app.database import get_db
from app.feedback import RateLimiter
from app.geo.neighborhood import get_all_neighborhoods
from app.models.users import Subscription, User
from app.notifications.names import join_names
from app.notifications.tokens import (
    generate_confirm_token,
    generate_manage_token,
    generate_unsubscribe_token,
    verify_confirm_token,
    verify_manage_request,
    verify_manage_token,
    verify_unsubscribe_token,
)

logger = logging.getLogger(__name__)

router = APIRouter(tags=["signup"])
templates = Jinja2Templates(directory="app/templates")
templates.env.globals["above_limit_label"] = ABOVE_LIMIT_LABEL
templates.env.globals["privacy_path"] = PRIVACY_PATH
templates.env.globals["terms_path"] = TERMS_PATH
templates.env.globals["feedback_path"] = FEEDBACK_PATH
analytics.register(templates)
environment.register(templates)

# An apostrophe is valid before the @ (o'brien@...); sign-up and feedback both use this.
_EMAIL_RE = re.compile(r"^[a-zA-Z0-9._%+'\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$")


def _validate_email(email: str) -> bool:
    return bool(_EMAIL_RE.match(email.strip()))


# D-16: how often the sign-up form may email one address (and all addresses).
signup_email_limiter = RateLimiter(per_visitor=SIGNUP_EMAIL_MAX_PER_ADDRESS,
                                   site_wide=SIGNUP_EMAIL_MAX_SITE_WIDE,
                                   window=SIGNUP_EMAIL_WINDOW_SECONDS)


def _address_key(email: str) -> str:
    """A keyed hash of the address for the rate limiter, never the address itself."""
    return hmac.new(settings.secret_key.encode(), email.encode(), hashlib.sha256).hexdigest()


def _may_email(email: str) -> bool:
    if signup_email_limiter.allow(_address_key(email)):
        return True
    logger.info("Sign-up email not sent: over the sign-up email rate limit")
    return False


# --- GET /pfas-info ---
@router.get("/pfas-info", response_class=HTMLResponse)
def pfas_info(request: Request):
    """F-8: the About PFAS page. Its text and links are operator-approved and live in
    the template and app/config.py (no longer in site_config)."""
    return templates.TemplateResponse("pfas_info.html", {
        "request": request,
        "resources": ABOUT_PFAS_RESOURCES,
        "statuses": STATUS_COLORS,
        "mcl": MCL,
        "ih_threshold": IH_THRESHOLD,
    })


# --- GET /privacy (F-3) ---
@router.get(PRIVACY_PATH, response_class=HTMLResponse)
def privacy(request: Request):
    return templates.TemplateResponse("privacy.html", {
        "request": request,
        "last_updated": PRIVACY_LAST_UPDATED,
    })


# --- GET /terms (F-2) ---
@router.get(TERMS_PATH, response_class=HTMLResponse)
def terms(request: Request):
    return templates.TemplateResponse("terms.html", {
        "request": request,
        "last_updated": TERMS_LAST_UPDATED,
        "about_data_id": TERMS_ABOUT_DATA_ID,
    })


# --- GET /signup ---
@router.get("/signup", response_class=HTMLResponse)
def signup_form(
    request: Request,
    neighborhood: Optional[str] = None,
    db: Session = Depends(get_db),
):
    neighborhoods = get_all_neighborhoods()
    return templates.TemplateResponse("signup.html", {
        "request": request,
        "neighborhoods": neighborhoods,
        "pre_neighborhood": neighborhood,
        "error": None,
    })


# --- POST /signup ---
@router.post("/signup", response_class=HTMLResponse)
def signup_submit(
    request: Request,
    email: str = Form(...),
    mobile: str = Form(""),
    neighborhoods: list = Form([], alias="neighborhoods"),
    db: Session = Depends(get_db),
):
    all_neighborhoods = get_all_neighborhoods()
    email = email.strip().lower()
    mobile = mobile.strip() or None

    # Validate email
    if not _validate_email(email):
        return templates.TemplateResponse("signup.html", {
            "request": request,
            "neighborhoods": all_neighborhoods,
            "pre_neighborhood": None,
            "error": "Please enter a valid email address.",
        })

    # Validate at least one neighborhood selected
    if not neighborhoods:
        return templates.TemplateResponse("signup.html", {
            "request": request,
            "neighborhoods": all_neighborhoods,
            "pre_neighborhood": None,
            "error": "Please select at least one neighborhood.",
        })

    # D-16: every case below ends on the same "check your email" page, so the form
    # never reveals whether an address is subscribed. Emails are rate-limited per
    # address (_may_email).
    existing = db.query(User).filter(User.email == email).first()
    if existing:
        if existing.unsubscribed_at or existing.confirmed_at is None:
            # Resubscribing, or a sign-up that was never confirmed: take the new
            # choices and send a fresh confirmation link.
            existing.unsubscribed_at = None
            existing.confirmed_at = None
            existing.mobile = mobile
            # Remove old subscriptions, add new ones
            for sub in existing.subscriptions:
                db.delete(sub)
            for i, hood in enumerate(neighborhoods):
                db.add(Subscription(
                    user_id=existing.id,
                    neighborhood=hood,
                    is_primary=(i == 0),
                ))
            db.commit()
            db.refresh(existing)
            if _may_email(email):
                _send_confirmation(existing, db)
        elif _may_email(email):
            # Already confirmed: change nothing (anyone can type any address);
            # email a fresh manage link instead, carrying any neighborhoods asked for.
            valid = set(all_neighborhoods)
            _send_manage_link(existing, db, [h for h in neighborhoods if h in valid])
        return templates.TemplateResponse("signup_success.html", {
            "request": request,
            "email": email,
        })

    # Create new user (unconfirmed)
    user = User(email=email, mobile=mobile)
    db.add(user)
    db.flush()

    for i, hood in enumerate(neighborhoods):
        db.add(Subscription(
            user_id=user.id,
            neighborhood=hood,
            is_primary=(i == 0),
        ))
    db.commit()
    db.refresh(user)

    if _may_email(email):
        _send_confirmation(user, db)

    return templates.TemplateResponse("signup_success.html", {
        "request": request,
        "email": email,
    })


def _send_confirmation(user: User, db: Session):
    """Send confirmation email (imported lazily to avoid circular imports)."""
    try:
        from app.notifications.email import send_confirmation_email
        send_confirmation_email(user, db)
    except Exception:
        logger.exception("Failed to send confirmation email to %s", user.email)


def _send_manage_link(user: User, db: Session, requested=None):
    """D-16: manage-link email for an already-confirmed address (imported lazily)."""
    try:
        from app.notifications.email import send_manage_link_email
        send_manage_link_email(user, db, requested)
    except Exception:
        logger.exception("Failed to send manage-link email")


# --- GET /confirm/{token} ---
@router.get("/confirm/{token}", response_class=HTMLResponse)
def confirm_subscription(request: Request, token: str, db: Session = Depends(get_db)):
    user_id = verify_confirm_token(token)
    if not user_id:
        return templates.TemplateResponse("confirm_success.html", {
            "request": request,
            "success": False,
            "error": "Invalid or corrupted confirmation link.",
        })

    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        return templates.TemplateResponse("confirm_success.html", {
            "request": request,
            "success": False,
            "error": "Account not found.",
        })

    if not user.confirmed_at:
        user.confirmed_at = datetime.now(timezone.utc)
    user.last_active_at = datetime.now(timezone.utc)
    db.commit()

    hood_names = [s.neighborhood for s in user.subscriptions]

    return templates.TemplateResponse("confirm_success.html", {
        "request": request,
        "success": True,
        "neighborhoods": hood_names,
        "error": None,
    })


# --- GET /unsubscribe/{token} ---
@router.get("/unsubscribe/{token}", response_class=HTMLResponse)
def unsubscribe(request: Request, token: str, db: Session = Depends(get_db)):
    user_id = verify_unsubscribe_token(token)
    if not user_id:
        return templates.TemplateResponse("unsubscribe_success.html", {
            "request": request,
            "success": False,
            "error": "Invalid unsubscribe link.",
        })

    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        return templates.TemplateResponse("unsubscribe_success.html", {
            "request": request,
            "success": False,
            "error": "Account not found.",
        })

    if not user.unsubscribed_at:
        user.unsubscribed_at = datetime.now(timezone.utc)
    user.last_active_at = datetime.now(timezone.utc)
    db.commit()

    return templates.TemplateResponse("unsubscribe_success.html", {
        "request": request,
        "success": True,
        "error": None,
    })


# --- GET /unsubscribe (query param version for email links) ---
@router.get("/unsubscribe", response_class=HTMLResponse)
def unsubscribe_query(request: Request, token: str = Query(""), db: Session = Depends(get_db)):
    if not token:
        return templates.TemplateResponse("unsubscribe_success.html", {
            "request": request,
            "success": False,
            "error": "Missing unsubscribe token.",
        })
    return unsubscribe(request, token, db)


# --- GET /manage/{token} ---
@router.get("/manage/{token}", response_class=HTMLResponse)
def manage_subscriptions(request: Request, token: str, db: Session = Depends(get_db)):
    user_id, requested = verify_manage_request(token)
    if not user_id:
        return templates.TemplateResponse("manage.html", {
            "request": request,
            "expired": True,
            "user": None,
            "current_neighborhoods": [],
            "all_neighborhoods": [],
            "token": token,
            "success": None,
        })

    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        return templates.TemplateResponse("manage.html", {
            "request": request,
            "expired": False,
            "user": None,
            "current_neighborhoods": [],
            "all_neighborhoods": [],
            "token": token,
            "success": None,
        })

    user.last_active_at = datetime.now(timezone.utc)
    db.commit()

    current = [s.neighborhood for s in user.subscriptions]
    all_neighborhoods = get_all_neighborhoods()
    # D-16: neighborhoods asked for on the sign-up form, shown checked and marked;
    # nothing is saved until Save. Unknown names are dropped.
    new = [h for h in dict.fromkeys(requested) if h in all_neighborhoods and h not in current]

    return templates.TemplateResponse("manage.html", {
        "request": request,
        "expired": False,
        "user": user,
        "current_neighborhoods": current,
        "new_neighborhoods": new,
        "new_names": join_names(new),
        "all_neighborhoods": all_neighborhoods,
        "token": token,
        "success": None,
    })


# --- GET /manage (query param version for email links) ---
@router.get("/manage", response_class=HTMLResponse)
def manage_query(request: Request, token: str = Query(""), db: Session = Depends(get_db)):
    if not token:
        return templates.TemplateResponse("manage.html", {
            "request": request,
            "expired": True,
            "user": None,
            "current_neighborhoods": [],
            "all_neighborhoods": [],
            "token": "",
            "success": None,
        })
    return manage_subscriptions(request, token, db)


# --- POST /manage/{token} ---
@router.post("/manage/{token}", response_class=HTMLResponse)
def manage_save(
    request: Request,
    token: str,
    neighborhoods: list = Form([], alias="neighborhoods"),
    db: Session = Depends(get_db),
):
    user_id = verify_manage_token(token)
    if not user_id:
        return templates.TemplateResponse("manage.html", {
            "request": request,
            "expired": True,
            "user": None,
            "current_neighborhoods": [],
            "all_neighborhoods": [],
            "token": token,
            "success": None,
        })

    user = db.query(User).filter(User.id == user_id).first()
    if not user:
        return RedirectResponse(url="/signup", status_code=303)

    # None checked: change nothing and say so (the page script normally stops this).
    if not neighborhoods:
        return templates.TemplateResponse("manage.html", {
            "request": request,
            "expired": False,
            "user": user,
            "current_neighborhoods": [s.neighborhood for s in user.subscriptions],
            "all_neighborhoods": get_all_neighborhoods(),
            "token": token,
            "success": None,
            "error": "Please choose at least one neighborhood. To stop all alerts, use the unsubscribe link in any alert email.",
        })

    # Keep the rows of neighborhoods that stay checked, so their start date (D-7:
    # results count as new from it) doesn't reset; only add or remove the rest.
    chosen = list(dict.fromkeys(neighborhoods))
    kept = {}
    for sub in list(user.subscriptions):
        if sub.neighborhood in chosen and sub.neighborhood not in kept:
            kept[sub.neighborhood] = sub
        else:
            db.delete(sub)
    db.flush()
    for i, hood in enumerate(chosen):
        if hood in kept:
            kept[hood].is_primary = (i == 0)
        else:
            db.add(Subscription(
                user_id=user.id,
                neighborhood=hood,
                is_primary=(i == 0),
            ))

    user.last_active_at = datetime.now(timezone.utc)
    db.commit()

    current = [s.neighborhood for s in user.subscriptions]

    return templates.TemplateResponse("manage.html", {
        "request": request,
        "expired": False,
        "user": user,
        "current_neighborhoods": current,
        "all_neighborhoods": get_all_neighborhoods(),
        "token": token,
        "success": "Subscriptions updated successfully.",
    })
