"""Self-contained archive files produced by ``compact``.

An archive is a standalone file that can be read without any other part of the
database directory.  Layout (all integers little-endian, checksums CRC32)::

    MAGIC (8 bytes) b"HOTARC01"
    VERSION u32(=1)  CHANNEL u8 (1=hot, 2=ref)
    MAX_BATCH u64    COUNT u32
    repeated COUNT frames:
        u32 key_len   key bytes
        i64 millivolts   u64 batch
        u32 raw_len   raw bytes   u32 crc32(raw)
    footer:
        u32 header_crc32(everything before it)
        b"HOTEND01" (8 bytes)

Frames are ordered by key ascending, matching ``scan``.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

MAGIC = b"HOTARC01"
END_MARKER = b"HOTEND01"
ARCHIVE_VERSION = 1

CHANNEL_ID = {"hot": 1, "ref": 2}
ID_CHANNEL = {1: "hot", 2: "ref"}


@dataclass(frozen=True)
class ArchivedRecord:
    """One key's latest record captured inside an archive."""

    channel: str
    key: str
    millivolts: int
    batch: int
    raw: bytes


class ArchiveError(Exception):
    """Raised when an archive file is truncated or otherwise corrupt."""


def _frame(key: str, millivolts: int, batch: int, raw: bytes) -> bytes:
    kb = key.encode("utf-8")
    return b"".join(
        (
            struct.pack("<I", len(kb)),
            kb,
            struct.pack("<qi", millivolts, batch),
            struct.pack("<I", len(raw)),
            raw,
            struct.pack("<I", zlib.crc32(raw) & 0xFFFFFFFF),
        )
    )


def serialize(channel: str, max_batch: int, records: list[ArchivedRecord]) -> bytes:
    """Serialize one compaction result into standalone archive bytes."""
    if channel not in CHANNEL_ID:
        raise ValueError("archive channel must be hot or ref")
    ordered = sorted(records, key=lambda r: r.key)
    out = bytearray()
    out += MAGIC
    out += struct.pack("<IIQ", ARCHIVE_VERSION, CHANNEL_ID[channel], max_batch)
    out += struct.pack("<I", len(ordered))
    for rec in ordered:
        if rec.channel != channel:
            raise ValueError("all archived records must match the archive channel")
        out += _frame(rec.key, rec.millivolts, rec.batch, rec.raw)
    body_crc = zlib.crc32(bytes(out)) & 0xFFFFFFFF
    out += struct.pack("<I", body_crc)
    out += END_MARKER
    return bytes(out)


def deserialize(data: bytes) -> tuple[str, int, list[ArchivedRecord]]:
    """Parse archive bytes back into ``(channel, max_batch, records)``."""
    if len(data) < 8 or data[:8] != MAGIC:
        raise ArchiveError("bad archive magic")
    if len(data) < 8 + 4 + 4 + 8 + 4 + 4 + 8:
        raise ArchiveError("archive truncated")
    if data[-8:] != END_MARKER:
        raise ArchiveError("archive truncated (missing end marker)")
    (stored_crc,) = struct.unpack("<I", data[-12:-8])
    body = data[:-12]
    if (zlib.crc32(body) & 0xFFFFFFFF) != stored_crc:
        raise ArchiveError("archive checksum mismatch")
    pos = 8
    version, chan_id, max_batch = struct.unpack_from("<IIQ", data, pos)
    pos += 16
    if version != ARCHIVE_VERSION:
        raise ArchiveError(f"unsupported archive version {version}")
    if chan_id not in ID_CHANNEL:
        raise ArchiveError("unknown archive channel id")
    channel = ID_CHANNEL[chan_id]
    (count,) = struct.unpack_from("<I", data, pos)
    pos += 4
    records: list[ArchivedRecord] = []
    for _ in range(count):
        (klen,) = struct.unpack_from("<I", data, pos)
        pos += 4
        key = data[pos : pos + klen].decode("utf-8")
        pos += klen
        millivolts, batch = struct.unpack_from("<qi", data, pos)
        pos += 12
        (rlen,) = struct.unpack_from("<I", data, pos)
        pos += 4
        raw = data[pos : pos + rlen]
        pos += rlen
        (crc,) = struct.unpack_from("<I", data, pos)
        pos += 4
        if (zlib.crc32(raw) & 0xFFFFFFFF) != crc:
            raise ArchiveError(f"payload checksum mismatch for key {key!r}")
        records.append(ArchivedRecord(channel, key, millivolts, batch, raw))
    if pos != len(body):
        raise ArchiveError("archive has trailing bytes")
    return channel, max_batch, records


# Public module-level aliases.
serialize_archive = serialize
deserialize_archive = deserialize
