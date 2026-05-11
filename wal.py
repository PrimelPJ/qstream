"""
qstream/wal.py

Write-Ahead Log (WAL) for message durability.

Messages are appended as length-prefixed binary records to a flat file.
On startup, the WAL is replayed to reconstruct in-memory state.
Supports:
  - Append (O(1) amortized)
  - Replay from offset
  - Segment rotation when size threshold is exceeded
  - Checksum per record (CRC32)

Record format (binary, little-endian):
  [4B magic][4B crc32][8B timestamp_ns][4B payload_len][payload_len B payload]
"""

import os
import struct
import time
import zlib
import json
import threading
from pathlib import Path
from typing import Iterator, Optional, Tuple
import logging

logger = logging.getLogger("qstream.wal")

MAGIC = b"QWAL"
HEADER_SIZE = 4 + 4 + 8 + 4   # magic + crc + ts + len = 20 bytes
MAX_SEGMENT_SIZE = 64 * 1024 * 1024  # 64 MiB per segment


class WALRecord:
    __slots__ = ("offset", "timestamp_ns", "payload")

    def __init__(self, offset: int, timestamp_ns: int, payload: bytes):
        self.offset = offset
        self.timestamp_ns = timestamp_ns
        self.payload = payload

    def to_dict(self) -> dict:
        return json.loads(self.payload)


class WALSegment:
    """A single WAL segment file."""

    def __init__(self, path: Path, mode: str = "ab+"):
        self.path = path
        self._f = open(path, mode)
        self._lock = threading.Lock()
        self._size = os.path.getsize(path)

    def append(self, payload: bytes) -> int:
        """Write record; returns byte offset of this record."""
        ts = time.time_ns()
        crc = zlib.crc32(payload) & 0xFFFFFFFF
        header = struct.pack("<4sIQI", MAGIC, crc, ts, len(payload))
        record = header + payload
        with self._lock:
            offset = self._size
            self._f.write(record)
            self._f.flush()
            os.fsync(self._f.fileno())
            self._size += len(record)
            return offset

    def iter_records(self, from_offset: int = 0) -> Iterator[WALRecord]:
        with open(self.path, "rb") as f:
            f.seek(from_offset)
            offset = from_offset
            while True:
                header = f.read(HEADER_SIZE)
                if len(header) < HEADER_SIZE:
                    break
                magic, crc, ts, plen = struct.unpack("<4sIQI", header)
                if magic != MAGIC:
                    logger.warning(f"WAL corruption at offset {offset}: bad magic")
                    break
                payload = f.read(plen)
                if len(payload) < plen:
                    logger.warning(f"WAL truncated at offset {offset}")
                    break
                actual_crc = zlib.crc32(payload) & 0xFFFFFFFF
                if actual_crc != crc:
                    logger.error(f"WAL checksum mismatch at offset {offset}")
                    break
                yield WALRecord(offset=offset, timestamp_ns=ts, payload=payload)
                offset += HEADER_SIZE + plen

    @property
    def size(self) -> int:
        return self._size

    def close(self):
        self._f.close()


class WAL:
    """
    Multi-segment WAL.
    Automatically rotates to a new segment when current exceeds MAX_SEGMENT_SIZE.
    """

    def __init__(self, directory: str):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self._segments: list[WALSegment] = []
        self._lock = threading.Lock()
        self._open_segments()

    def _open_segments(self):
        files = sorted(self.dir.glob("seg_*.wal"))
        if not files:
            self._new_segment()
        else:
            for f in files:
                self._segments.append(WALSegment(f))

    def _new_segment(self):
        idx = len(self._segments)
        path = self.dir / f"seg_{idx:06d}.wal"
        seg = WALSegment(path, mode="ab+")
        self._segments.append(seg)
        logger.debug(f"WAL: new segment {path}")
        return seg

    def append(self, record: dict) -> Tuple[int, int]:
        """
        Append a JSON-serializable record.
        Returns (segment_index, byte_offset).
        """
        payload = json.dumps(record, separators=(",", ":")).encode()
        with self._lock:
            seg = self._segments[-1]
            if seg.size >= MAX_SEGMENT_SIZE:
                seg = self._new_segment()
            seg_idx = len(self._segments) - 1
            offset = seg.append(payload)
            return seg_idx, offset

    def replay(self, from_segment: int = 0, from_offset: int = 0) -> Iterator[WALRecord]:
        for i, seg in enumerate(self._segments):
            if i < from_segment:
                continue
            start = from_offset if i == from_segment else 0
            yield from seg.iter_records(from_offset=start)

    def close(self):
        for seg in self._segments:
            seg.close()

    def segment_count(self) -> int:
        return len(self._segments)
