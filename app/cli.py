"""Small console entry point so the API can be started without uvicorn flags."""
from __future__ import annotations

import os


def main() -> None:
    import uvicorn

    uvicorn.run(
        "app.main:app",
        host=os.environ.get("TRACK_HOST", ""),
        port=int(os.environ.get("TRACK_PORT", "8000")),
        log_level=os.environ.get("TRACK_LOG_LEVEL", "info"),
    )


if __name__ == "__main__":
    main()
