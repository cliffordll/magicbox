import json
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


class CLIError(Exception):
    """An expected CLI request or usage failure."""


def request(
    method: str,
    path: str,
    base_url: str,
    timeout: float,
    payload: dict[str, object] | None = None,
) -> str:
    url = f"{base_url.rstrip('/')}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    http_request = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(http_request, timeout=timeout) as response:  # noqa: S310
            return response.read().decode("utf-8")
    except HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            detail = json.loads(body).get("detail", body)
        except json.JSONDecodeError:
            detail = body or exc.reason
        raise CLIError(f"HTTP {exc.code}: {detail}") from exc
    except URLError as exc:
        raise CLIError(f"Cannot connect to {base_url}: {exc.reason}") from exc
