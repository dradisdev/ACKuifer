"""FastAPI application entry point."""

from datetime import datetime, timezone

from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse
from fastapi.exception_handlers import http_exception_handler
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.secret_guard import enforce_secrets

# S-1: on Railway, refuse to start without a real ADMIN_PASSWORD and SECRET_KEY.
enforce_secrets("web")

from app import analytics, environment  # noqa: E402
from app.config import (  # noqa: E402
    NOT_FOUND_PLAIN_PREFIXES,
    PRIVACY_PATH,
    ROBOTS_TXT,
    ROBOTS_TXT_PATH,
    TERMS_PATH,
)
from app.routers import admin, api, feedback, map, signup  # noqa: E402

app = FastAPI(title="ACKuifer", version="1.0.0")
# F-9: keep search engines out until launch (and on staging, always).
app.add_middleware(environment.NoIndexMiddleware)

templates = Jinja2Templates(directory="app/templates")
templates.env.globals["privacy_path"] = PRIVACY_PATH
templates.env.globals["terms_path"] = TERMS_PATH
analytics.register(templates)
environment.register(templates)


@app.exception_handler(StarletteHTTPException)
async def not_found_page(request: Request, exc: StarletteHTTPException):
    """A-1: browsers get a real "page not found" page; everything else is unchanged."""
    if (exc.status_code == 404
            and "text/html" in request.headers.get("accept", "")
            and not request.url.path.startswith(NOT_FOUND_PLAIN_PREFIXES)):
        return templates.TemplateResponse("404.html", {"request": request}, status_code=404)
    return await http_exception_handler(request, exc)


@app.get(ROBOTS_TXT_PATH, response_class=PlainTextResponse)
def robots_txt():
    """F-9: crawling allowed; whether pages may be indexed is the X-Robots-Tag header."""
    return ROBOTS_TXT


@app.get("/health")
def health_check():
    return {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat()}

# Mount static files
app.mount("/static", StaticFiles(directory="app/static"), name="static")

# Include routers
app.include_router(map.router)
app.include_router(api.router)
app.include_router(signup.router)
app.include_router(feedback.router)
app.include_router(admin.router)
