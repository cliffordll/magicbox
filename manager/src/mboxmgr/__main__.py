import uvicorn

from mboxmgr.core.config import get_settings


def main() -> None:
    settings = get_settings()
    uvicorn.run(
        "mboxmgr.app:app",
        host=settings.host,
        port=settings.port,
        log_level=settings.log_level,
    )


if __name__ == "__main__":
    main()
