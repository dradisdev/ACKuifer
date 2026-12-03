"""Marks staging pages so browser tabs can tell staging from production."""

import os

from app.config import (
    RAILWAY_ENVIRONMENT_ENV_VAR,
    STAGING_ENVIRONMENT_NAME,
    STAGING_TITLE_SUFFIX,
)


def title_suffix() -> str:
    """The page-title suffix: set only in the staging Railway environment."""
    if os.environ.get(RAILWAY_ENVIRONMENT_ENV_VAR) == STAGING_ENVIRONMENT_NAME:
        return STAGING_TITLE_SUFFIX
    return ""


def register(templates) -> None:
    """Make {{ title_suffix }} available in a Jinja2Templates instance."""
    templates.env.globals["title_suffix"] = title_suffix()
