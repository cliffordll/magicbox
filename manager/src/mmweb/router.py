from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import HTMLResponse, RedirectResponse

router = APIRouter(include_in_schema=False)
INDEX_HTML = Path(__file__).with_name("index.html").read_text(encoding="utf-8")


@router.get("/admin", response_class=RedirectResponse)
async def admin_redirect() -> RedirectResponse:
    return RedirectResponse("/admin/", status_code=307)


@router.get("/admin/", response_class=HTMLResponse)
async def admin_index() -> HTMLResponse:
    return HTMLResponse(INDEX_HTML)
