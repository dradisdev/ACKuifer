"""A-1: Plausible analytics settings for the public page templates."""

import os

from app.config import (
    ANALYTICS_EVENTS,
    ANALYTICS_KEPT_QUERY_PARAMS,
    ANALYTICS_MAX_PATH_SEGMENT,
    ANALYTICS_REPORT_PREFIX,
    ANALYTICS_SEARCH_PREFIX,
    ANALYTICS_TOKEN_PATHS,
    PLAUSIBLE_ENVIRONMENT_NAME,
    PLAUSIBLE_SCRIPT_URL,
    RAILWAY_ENVIRONMENT_ENV_VAR,
)


def analytics_config():
    """What templates/_analytics.html needs, or None outside production."""
    if os.environ.get(RAILWAY_ENVIRONMENT_ENV_VAR) != PLAUSIBLE_ENVIRONMENT_NAME:
        return None
    return {
        "script_url": PLAUSIBLE_SCRIPT_URL,
        "events": ANALYTICS_EVENTS,
        "search_prefix": ANALYTICS_SEARCH_PREFIX,
        "report_prefix": ANALYTICS_REPORT_PREFIX,
        "keep_params": list(ANALYTICS_KEPT_QUERY_PARAMS),
        "token_paths": list(ANALYTICS_TOKEN_PATHS),
        "max_segment": ANALYTICS_MAX_PATH_SEGMENT,
    }


def register(templates) -> None:
    """Make the analytics include work in a Jinja2Templates instance."""
    templates.env.globals["analytics_config"] = analytics_config
