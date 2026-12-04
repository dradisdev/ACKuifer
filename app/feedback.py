"""F-1: the feedback form's rules: spam checks, the page it came from, saving, the email.

Spam protection is a honeypot field plus rate limits counted in memory only. A visitor
is counted under a keyed hash of their address (HMAC with SECRET_KEY), never the
address itself, and nothing about it is stored in the database or logged. Counts
reset when the web service restarts, which is fine for a soft launch.
"""

import hashlib
import hmac
import logging
import threading
import time
from collections import defaultdict, deque
from typing import Optional
from urllib.parse import urlparse

from app.config import (
    FEEDBACK_DEFAULT_TOPIC,
    FEEDBACK_MAX_MESSAGE_CHARS,
    FEEDBACK_MAX_PAGE_CHARS,
    FEEDBACK_MAX_PER_VISITOR,
    FEEDBACK_MAX_SITE_WIDE,
    FEEDBACK_RATE_WINDOW_SECONDS,
    FEEDBACK_TOPICS,
    settings,
)
from app.models.feedback import Feedback

logger = logging.getLogger(__name__)


class RateLimiter:
    """Sliding-window counts per visitor key and site-wide, in memory."""

    def __init__(self, per_visitor=FEEDBACK_MAX_PER_VISITOR, site_wide=FEEDBACK_MAX_SITE_WIDE,
                 window=FEEDBACK_RATE_WINDOW_SECONDS, clock=time.monotonic):
        self.per_visitor, self.site_wide, self.window, self.clock = per_visitor, site_wide, window, clock
        self._visitors = defaultdict(deque)
        self._site = deque()
        self._lock = threading.Lock()

    def _trim(self, q, now):
        while q and now - q[0] >= self.window:
            q.popleft()

    def allow(self, visitor_key: str) -> bool:
        """Count one submission; False (and nothing counted) when over a limit."""
        with self._lock:
            now = self.clock()
            self._trim(self._site, now)
            for key in [k for k, q in self._visitors.items() if not q or now - q[-1] >= self.window]:
                del self._visitors[key]  # forget visitors once their window has passed
            q = self._visitors[visitor_key]
            self._trim(q, now)
            if len(q) >= self.per_visitor or len(self._site) >= self.site_wide:
                return False
            q.append(now)
            self._site.append(now)
            return True


limiter = RateLimiter()


def visitor_key(request) -> str:
    """A keyed hash of the visitor's address (Railway's proxy forwards it), never the address."""
    headers = request.headers
    forwarded = headers.get("x-forwarded-for", "")
    addr = (headers.get("x-real-ip")
            or (forwarded.split(",")[-1].strip() if forwarded else "")
            or (request.client.host if request.client else ""))
    return hmac.new(settings.secret_key.encode(), addr.encode(), hashlib.sha256).hexdigest()


def page_from(raw: Optional[str], site_host: Optional[str]) -> Optional[str]:
    """The path of a page on this site (no query string, no fragment), or None.

    Map searches never put an address in a URL (F-3), but the query string is dropped anyway.
    """
    if not raw:
        return None
    try:
        u = urlparse(raw.strip())
    except ValueError:
        return None
    if u.scheme or u.netloc:
        if u.scheme not in ("http", "https") or (site_host and u.hostname != site_host):
            return None
    path = u.path or "/"
    if not path.startswith("/") or path.startswith("//"):
        return None
    return path[:FEEDBACK_MAX_PAGE_CHARS]


def topic_key(raw: Optional[str]) -> str:
    return raw if raw in FEEDBACK_TOPICS else FEEDBACK_DEFAULT_TOPIC


def save_and_send(db, topic: str, message: str, page: Optional[str], email: Optional[str]) -> Feedback:
    """Save first (the admin list is the record), then email the operator."""
    from app.notifications.email import send_feedback_email

    row = Feedback(topic=topic, message=message[:FEEDBACK_MAX_MESSAGE_CHARS], page=page, email=email or None)
    db.add(row)
    db.commit()
    db.refresh(row)
    if not send_feedback_email(FEEDBACK_TOPICS[topic], row.message, page, row.email, row.id):
        logger.error("Feedback #%s saved but the email was not sent; it is listed in /admin", row.id)
    return row
