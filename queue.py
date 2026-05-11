"""
qstream/queue.py

Core queue engine with SQS-inspired semantics:
  - At-least-once delivery
  - Visibility timeouts (message hidden from others while being processed)
  - Dead-letter queue (DLQ) after max_receive_count failures
  - Priority levels (0-9, higher = more urgent)
  - Message deduplication window (5 minutes by default)
  - Consumer groups with independent read offsets
  - Persistent via WAL
"""

import asyncio
import heapq
import time
import uuid
import hashlib
import json
import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set
from collections import defaultdict

from wal import WAL

logger = logging.getLogger("qstream.queue")


@dataclass(order=True)
class QueueMessage:
    # heapq ordering: lower score = higher priority
    sort_key: tuple = field(compare=True)

    # Non-compared fields
    message_id: str = field(compare=False)
    body: dict = field(compare=False)
    priority: int = field(compare=False)        # 0-9
    enqueue_ts: float = field(compare=False)
    delay_until: float = field(compare=False)   # 0 = immediate
    receive_count: int = field(compare=False, default=0)
    attributes: dict = field(compare=False, default_factory=dict)
    dedup_id: Optional[str] = field(compare=False, default=None)

    @classmethod
    def create(cls, body: dict, priority: int = 5,
               delay_seconds: float = 0, attributes: dict = None,
               dedup_id: str = None) -> "QueueMessage":
        now = time.time()
        msg_id = str(uuid.uuid4())
        return cls(
            sort_key=(-(priority), now, msg_id),   # negate: higher priority first
            message_id=msg_id,
            body=body,
            priority=priority,
            enqueue_ts=now,
            delay_until=now + delay_seconds,
            attributes=attributes or {},
            dedup_id=dedup_id,
        )

    def to_dict(self) -> dict:
        return {
            "message_id": self.message_id,
            "body": self.body,
            "priority": self.priority,
            "enqueue_ts": self.enqueue_ts,
            "delay_until": self.delay_until,
            "receive_count": self.receive_count,
            "attributes": self.attributes,
            "dedup_id": self.dedup_id,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "QueueMessage":
        msg = cls(
            sort_key=(-(d["priority"]), d["enqueue_ts"], d["message_id"]),
            message_id=d["message_id"],
            body=d["body"],
            priority=d["priority"],
            enqueue_ts=d["enqueue_ts"],
            delay_until=d["delay_until"],
            receive_count=d.get("receive_count", 0),
            attributes=d.get("attributes", {}),
            dedup_id=d.get("dedup_id"),
        )
        return msg


@dataclass
class InflightMessage:
    message: QueueMessage
    receipt_handle: str
    visible_at: float          # monotonic time when visibility expires
    consumer_id: str


@dataclass
class QueueConfig:
    name: str
    visibility_timeout: float = 30.0    # seconds
    max_receive_count: int = 5          # before DLQ
    dedup_window: float = 300.0         # 5 min deduplication
    wal_dir: str = "./wal_data"
    dlq_name: Optional[str] = None


class Queue:
    """
    A single persistent queue with WAL-backed durability.
    """

    def __init__(self, config: QueueConfig, dlq: Optional["Queue"] = None):
        self.config = config
        self.name = config.name
        self._dlq = dlq
        self._heap: list[QueueMessage] = []           # min-heap
        self._inflight: Dict[str, InflightMessage] = {}  # receipt_handle -> msg
        self._dedup_cache: Dict[str, float] = {}      # dedup_id -> expire_ts
        self._message_ids: Set[str] = set()

        self._wal = WAL(f"{config.wal_dir}/{config.name}")
        self._lock = asyncio.Lock()

        self._metrics = {
            "enqueued": 0,
            "delivered": 0,
            "acknowledged": 0,
            "dlq_sent": 0,
            "nacked": 0,
        }

        self._replay_wal()

    # ------------------------------------------------------------------ #
    #  Public API                                                         #
    # ------------------------------------------------------------------ #

    async def send(self, body: dict, priority: int = 5,
                   delay_seconds: float = 0,
                   attributes: dict = None,
                   dedup_id: str = None) -> str:
        """Enqueue a message. Returns message_id."""
        async with self._lock:
            # Deduplication check
            if dedup_id:
                if self._is_duplicate(dedup_id):
                    logger.debug(f"[{self.name}] dedup hit for {dedup_id}")
                    return dedup_id
                expire = time.time() + self.config.dedup_window
                self._dedup_cache[dedup_id] = expire

            msg = QueueMessage.create(
                body=body, priority=priority,
                delay_seconds=delay_seconds,
                attributes=attributes,
                dedup_id=dedup_id,
            )
            self._wal.append({"op": "ENQUEUE", "msg": msg.to_dict()})
            self._enqueue(msg)
            self._metrics["enqueued"] += 1
            logger.debug(f"[{self.name}] enqueued {msg.message_id} p={priority}")
            return msg.message_id

    async def receive(self, max_messages: int = 1,
                      wait_seconds: float = 0,
                      consumer_id: str = "default") -> List[dict]:
        """
        Pull up to max_messages from the queue.
        Blocks up to wait_seconds (long-polling).
        Hides messages for visibility_timeout seconds.
        """
        deadline = time.monotonic() + wait_seconds
        while True:
            async with self._lock:
                self._requeue_timed_out()
                messages = self._pop_visible(max_messages, consumer_id)
                if messages:
                    return messages

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return []
            await asyncio.sleep(min(0.1, remaining))

    async def ack(self, receipt_handle: str) -> bool:
        """Acknowledge successful processing. Permanently removes the message."""
        async with self._lock:
            inf = self._inflight.pop(receipt_handle, None)
            if inf is None:
                return False
            self._message_ids.discard(inf.message.message_id)
            self._wal.append({"op": "ACK", "receipt": receipt_handle,
                               "id": inf.message.message_id})
            self._metrics["acknowledged"] += 1
            return True

    async def nack(self, receipt_handle: str,
                   requeue: bool = True, delay: float = 0) -> bool:
        """Negative-acknowledge. Requeues (with optional delay) or sends to DLQ."""
        async with self._lock:
            inf = self._inflight.pop(receipt_handle, None)
            if inf is None:
                return False
            msg = inf.message
            # receive_count already incremented in _pop_visible; check against limit here
            if msg.receive_count >= self.config.max_receive_count and self._dlq:
                logger.info(f"[{self.name}] DLQ {msg.message_id} "
                            f"after {msg.receive_count} attempts")
                self._wal.append({"op": "DLQ", "id": msg.message_id})
                await self._dlq.send(
                    body={"original_queue": self.name, "message": msg.to_dict()},
                    priority=0,
                )
                self._message_ids.discard(msg.message_id)
                self._metrics["dlq_sent"] += 1
            elif requeue:
                msg.delay_until = time.time() + delay
                msg.sort_key = (-(msg.priority), msg.delay_until, msg.message_id)
                heapq.heappush(self._heap, msg)
                self._wal.append({"op": "REQUEUE", "msg": msg.to_dict()})
                self._metrics["nacked"] += 1

            return True

    async def change_visibility(self, receipt_handle: str,
                                new_timeout: float) -> bool:
        """Extend or shorten the visibility window for an inflight message."""
        async with self._lock:
            inf = self._inflight.get(receipt_handle)
            if inf is None:
                return False
            inf.visible_at = time.monotonic() + new_timeout
            return True

    def depth(self) -> int:
        return len(self._heap)

    def inflight_count(self) -> int:
        return len(self._inflight)

    def metrics(self) -> dict:
        return {
            **self._metrics,
            "depth": self.depth(),
            "inflight": self.inflight_count(),
        }

    # ------------------------------------------------------------------ #
    #  Internal helpers                                                   #
    # ------------------------------------------------------------------ #

    def _enqueue(self, msg: QueueMessage):
        self._message_ids.add(msg.message_id)
        heapq.heappush(self._heap, msg)

    def _pop_visible(self, n: int, consumer_id: str) -> List[dict]:
        now = time.time()
        mono = time.monotonic()
        results = []
        skipped = []
        while self._heap and len(results) < n:
            msg = heapq.heappop(self._heap)
            if msg.delay_until > now:
                skipped.append(msg)
                continue
            receipt = str(uuid.uuid4())
            inf = InflightMessage(
                message=msg,
                receipt_handle=receipt,
                visible_at=mono + self.config.visibility_timeout,
                consumer_id=consumer_id,
            )
            self._inflight[receipt] = inf
            msg.receive_count += 1
            self._metrics["delivered"] += 1
            results.append({
                **msg.to_dict(),
                "receipt_handle": receipt,
                "queue": self.name,
            })
        for m in skipped:
            heapq.heappush(self._heap, m)
        return results

    def _requeue_timed_out(self):
        mono = time.monotonic()
        timed_out = [
            (rh, inf) for rh, inf in self._inflight.items()
            if mono >= inf.visible_at
        ]
        for rh, inf in timed_out:
            del self._inflight[rh]
            msg = inf.message
            msg.sort_key = (-(msg.priority), time.time(), msg.message_id)
            heapq.heappush(self._heap, msg)
            logger.debug(f"[{self.name}] visibility timeout, requeued {msg.message_id}")

    def _is_duplicate(self, dedup_id: str) -> bool:
        expire = self._dedup_cache.get(dedup_id, 0)
        if time.time() < expire:
            return True
        self._dedup_cache.pop(dedup_id, None)
        return False

    def _replay_wal(self):
        """Reconstruct in-memory state from WAL on startup."""
        acked: Set[str] = set()
        dlq_ids: Set[str] = set()
        msgs: Dict[str, QueueMessage] = {}

        for record in self._wal.replay():
            op_data = record.to_dict()
            op = op_data.get("op")
            if op == "ENQUEUE":
                msg = QueueMessage.from_dict(op_data["msg"])
                msgs[msg.message_id] = msg
            elif op == "ACK":
                acked.add(op_data["id"])
            elif op == "DLQ":
                dlq_ids.add(op_data["id"])
            elif op == "REQUEUE":
                msg = QueueMessage.from_dict(op_data["msg"])
                msgs[msg.message_id] = msg

        for mid, msg in msgs.items():
            if mid not in acked and mid not in dlq_ids:
                self._enqueue(msg)

        logger.info(f"[{self.name}] WAL replay: {len(self._heap)} messages restored")
