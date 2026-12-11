import uvicorn

from mboxmonitor.config import Settings


def main() -> None:
    settings = Settings()
    uvicorn.run(
        "mboxmonitor.app:app",
        host=settings.host,
        port=settings.port,
        reload=False,
    )


if __name__ == "__main__":
    main()
