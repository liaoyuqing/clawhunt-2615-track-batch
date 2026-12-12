"""Bounded request body reading: gzip inflation and both size ceilings."""
from __future__ import annotations

import zlib

from ..config import Settings
from ..errors import TrackError

GZIP_HEADER = "gzip"


async def read_logical_body(request, settings: Settings) -> bytes:
    """Return the decoded body, enforcing the logical (inflated) size ceiling.

    The ceiling is applied to the payload after gzip inflation, so a small
    compressed body cannot smuggle an oversized batch past the limit. The read
    aborts as soon as either the compressed or the inflated byte count exceeds
    the configured hard cap, so a decompression bomb is never fully buffered.
    """
    encoding = (request.headers.get("content-encoding") or "").split(",")[0].strip().lower()
    if encoding not in ("", "identity", GZIP_HEADER):
        raise TrackError(
            415,
            "TRK_ENCODING_UNSUPPORTED",
            "only gzip content encoding is supported",
            {"encoding": encoding or "identity"},
        )

    inflater = zlib.decompressobj(16 + zlib.MAX_WBITS) if encoding == GZIP_HEADER else None
    chunks: list[bytes] = []
    compressed_total = 0
    logical_total = 0

    async for chunk in request.stream():
        if not chunk:
            continue
        compressed_total += len(chunk)
        if compressed_total > settings.max_inflated_bytes:
            raise TrackError(
                413,
                "TRK_BODY_TOO_LARGE",
                "request body exceeds the compressed size ceiling",
                {"limit": settings.max_body_bytes, "got": compressed_total, "unit": "bytes"},
            )
        if inflater is None:
            out = chunk
        else:
            try:
                out = inflater.decompress(chunk)
            except zlib.error as exc:
                raise TrackError(400, "TRK_GZIP_INVALID", "body is not valid gzip") from exc
        logical_total += len(out)
        if logical_total > settings.max_body_bytes:
            raise TrackError(
                413,
                "TRK_BODY_TOO_LARGE",
                "request body exceeds the size ceiling",
                {
                    "limit": settings.max_body_bytes,
                    "got": logical_total,
                    "unit": "bytes",
                    "content_encoding": encoding or "identity",
                },
            )
        chunks.append(out)

    if inflater is not None:
        try:
            tail = inflater.flush()
        except zlib.error as exc:
            raise TrackError(400, "TRK_GZIP_INVALID", "body is not valid gzip") from exc
        if not inflater.eof:
            raise TrackError(400, "TRK_GZIP_INVALID", "gzip stream ended unexpectedly")
        logical_total += len(tail)
        if logical_total > settings.max_body_bytes:
            raise TrackError(
                413,
                "TRK_BODY_TOO_LARGE",
                "request body exceeds the size ceiling",
                {"limit": settings.max_body_bytes, "got": logical_total, "unit": "bytes"},
            )
        chunks.append(tail)

    return b"".join(chunks)
