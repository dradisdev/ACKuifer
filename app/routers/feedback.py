"""F-1: the feedback form at /feedback, also the site's contact route (Terms, Privacy).

GET shows the form (the page it was opened from, as a path only). POST checks the
honeypot and the rate limits, saves, emails the operator, then redirects to the
thank-you view (so a reload never sends twice).
"""

import logging
from urllib.parse import urlparse

from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy.orm import Session

from app import analytics, environment
from app.config import (
    FEEDBACK_HONEYPOT_FIELD,
    FEEDBACK_MAX_MESSAGE_CHARS,
    FEEDBACK_PATH,
    FEEDBACK_TOPICS,
    PRIVACY_PATH,
    TERMS_PATH,
)
from app.database import get_db
from app.feedback import limiter, page_from, save_and_send, topic_key, visitor_key
from app.routers.signup import _validate_email

logger = logging.getLogger(__name__)

router = APIRouter(tags=["feedback"])
templates = Jinja2Templates(directory="app/templates")
templates.env.globals["privacy_path"] = PRIVACY_PATH
templates.env.globals["terms_path"] = TERMS_PATH
templates.env.globals["feedback_path"] = FEEDBACK_PATH
analytics.register(templates)
environment.register(templates)


def _form(request: Request, status_code: int = 200, **values):
    return templates.TemplateResponse("feedback.html", {
        "request": request,
        "topics": FEEDBACK_TOPICS,
        "honeypot": FEEDBACK_HONEYPOT_FIELD,
        "max_chars": FEEDBACK_MAX_MESSAGE_CHARS,
        "sent": False,
        "error": None,
        "form": {"topic": "", "message": "", "email": "", "page": "", **values.pop("form", {})},
        **values,
    }, status_code=status_code)


@router.get(FEEDBACK_PATH, response_class=HTMLResponse)
def feedback_form(request: Request):
    if request.query_params.get("sent") == "1":
        return _form(request, sent=True)
    page = page_from(request.headers.get("referer"), request.url.hostname)
    if page == FEEDBACK_PATH:
        page = None
    topic = request.query_params.get("topic")
    return _form(request, form={"page": page or "", "topic": topic if topic in FEEDBACK_TOPICS else ""})


@router.post(FEEDBACK_PATH, response_class=HTMLResponse)
async def feedback_submit(
    request: Request,
    topic: str = Form(""),
    message: str = Form(""),
    email: str = Form(""),
    page: str = Form(""),
    db: Session = Depends(get_db),
):
    sent = RedirectResponse(url=f"{FEEDBACK_PATH}?sent=1", status_code=303)
    form = await request.form()
    if form.get(FEEDBACK_HONEYPOT_FIELD):
        return sent  # a bot filled the hidden field: look the same, keep nothing
    values = {"topic": topic, "message": message, "email": email, "page": page}
    message = message.strip()
    email = email.strip()
    if not message:
        return _form(request, 400, form=values, error="Please write a message.")
    if len(message) > FEEDBACK_MAX_MESSAGE_CHARS:
        return _form(request, 400, form=values,
                     error=f"Please keep your message under {FEEDBACK_MAX_MESSAGE_CHARS} characters.")
    if email and not _validate_email(email):
        return _form(request, 400, form=values,
                     error="That email address doesn't look right. Leave it blank if you'd rather not give one.")
    if not limiter.allow(visitor_key(request)):
        return _form(request, 429, form=values,
                     error="Thanks, we've had several messages from you recently. Please try again in an hour.")
    row = save_and_send(db, topic_key(topic), message, page_from(page, urlparse(str(request.url)).hostname),
                        email.lower() or None)
    logger.info("Feedback #%s saved (%s)", row.id, row.topic)
    return sent
