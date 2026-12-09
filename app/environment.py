"""Per-environment behaviour: the staging title suffix, and (F-9) whether search
engines may index the site."""

import os

from app.config import (
    NOINDEX_HEADER_VALUE,
    RAILWAY_ENVIRONMENT_ENV_VAR,
    STAGING_ENVIRONMENT_NAME,
    STAGING_TITLE_SUFFIX,
    settings,
)


def title_suffix() -> str:
    """The page-title suffix: set only in the staging Railway environment."""
    if os.environ.get(RAILWAY_ENVIRONMENT_ENV_VAR) == STAGING_ENVIRONMENT_NAME:
        return STAGING_TITLE_SUFFIX
    return ""


def register(templates) -> None:
    """Make {{ title_suffix }} available in a Jinja2Templates instance."""
    templates.env.globals["title_suffix"] = title_suffix()


def search_indexing_allowed() -> bool:
    """F-9: only when ALLOW_SEARCH_INDEXING is true, and never on staging."""
    if os.environ.get(RAILWAY_ENVIRONMENT_ENV_VAR) == STAGING_ENVIRONMENT_NAME:
        return False
    return settings.allow_search_indexing


class NoIndexMiddleware:
    """F-9: add X-Robots-Tag to every HTTP response (pages, files, errors, redirects)
    unless search indexing is allowed. Checked per response, so it follows the setting."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_header(message):
            if message["type"] == "http.response.start" and not search_indexing_allowed():
                headers = [(k, v) for k, v in message.get("headers", []) if k.lower() != b"x-robots-tag"]
                headers.append((b"x-robots-tag", NOINDEX_HEADER_VALUE.encode()))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_with_header)
