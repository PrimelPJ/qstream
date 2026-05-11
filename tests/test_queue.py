"""
qstream/tests/test_queue.py

Tests for: WAL durability, at-least-once delivery, visibility timeouts,
DLQ promotion, priority ordering, deduplication, and batch operations.
"""

import asyncio
import os
import tempfile
import time
import pytest

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from queue import Queue, QueueConfig
from wal import WAL


# ------------------------------------------------------------------ #
#  Fixtures                                                           #
# ------------------------------------------------------------------ #

def make_queue(name="test", tmpdir=None, visibility_timeout=2.0,
               max_receive_count=3, dlq=None):
    if tmpdir is None:
        tmpdir = tempfile.mkdtemp()
    cfg = QueueConfig(
        name=name,
        visibility_timeout=visibility_timeout,
        max_receive_count=max_receive_count,
        wal_dir=tmpdir,
    )
    return Queue(cfg, dlq=dlq)


# ------------------------------------------------------------------ #
#  Basic send / receive / ack                                        #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_send_and_receive():
    q = make_queue()
    mid = await q.send({"hello": "world"})
    msgs = await q.receive(max_messages=1)
    assert len(msgs) == 1
    assert msgs[0]["body"] == {"hello": "world"}
    assert msgs[0]["message_id"] == mid


@pytest.mark.asyncio
async def test_ack_removes_message():
    q = make_queue()
    await q.send({"x": 1})
    msgs = await q.receive()
    rh = msgs[0]["receipt_handle"]
    await q.ack(rh)
    assert q.depth() == 0
    assert q.inflight_count() == 0


@pytest.mark.asyncio
async def test_nack_requeues():
    q = make_queue()
    await q.send({"x": 1})
    msgs = await q.receive()
    rh = msgs[0]["receipt_handle"]
    await q.nack(rh, requeue=True)
    assert q.depth() == 1
    assert q.inflight_count() == 0


# ------------------------------------------------------------------ #
#  Visibility timeout                                                 #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_inflight_not_redelivered_within_timeout():
    q = make_queue(visibility_timeout=5.0)
    await q.send({"x": 1})
    msgs1 = await q.receive()
    assert len(msgs1) == 1
    # Same message should NOT be delivered again before timeout
    msgs2 = await q.receive()
    assert len(msgs2) == 0


@pytest.mark.asyncio
async def test_visibility_timeout_redelivers():
    q = make_queue(visibility_timeout=0.1)
    await q.send({"x": 1})
    msgs1 = await q.receive()
    assert len(msgs1) == 1
    await asyncio.sleep(0.2)  # let visibility expire
    msgs2 = await q.receive()
    assert len(msgs2) == 1  # redelivered


@pytest.mark.asyncio
async def test_change_visibility_extends_window():
    q = make_queue(visibility_timeout=0.15)
    await q.send({"x": 1})
    msgs = await q.receive()
    rh = msgs[0]["receipt_handle"]
    # Extend before it expires
    await q.change_visibility(rh, new_timeout=10.0)
    await asyncio.sleep(0.2)  # original timeout would have expired
    # Should still be inflight (not requeued)
    assert q.inflight_count() == 1


# ------------------------------------------------------------------ #
#  Dead-Letter Queue                                                  #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_dlq_promotion_after_max_receives():
    with tempfile.TemporaryDirectory() as tmpdir:
        dlq = make_queue("dlq", tmpdir=tmpdir)
        q = make_queue("main", tmpdir=tmpdir, max_receive_count=3, dlq=dlq,
                       visibility_timeout=0.05)

        await q.send({"fail": True})

        for attempt in range(3):
            msgs = await q.receive()
            assert len(msgs) == 1
            rh = msgs[0]["receipt_handle"]
            await q.nack(rh, requeue=True)
            await asyncio.sleep(0.1)

        # After max_receive_count nacks, should be in DLQ
        assert q.depth() == 0
        # DLQ gets one message
        dlq_msgs = await dlq.receive()
        assert len(dlq_msgs) == 1
        assert dlq_msgs[0]["body"]["original_queue"] == "main"


# ------------------------------------------------------------------ #
#  Priority ordering                                                  #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_higher_priority_delivered_first():
    q = make_queue()
    await q.send({"p": 1}, priority=1)
    await q.send({"p": 9}, priority=9)
    await q.send({"p": 5}, priority=5)
    msgs = await q.receive(max_messages=3)
    priorities = [m["priority"] for m in msgs]
    assert priorities == sorted(priorities, reverse=True)


# ------------------------------------------------------------------ #
#  Deduplication                                                      #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_dedup_prevents_duplicate_enqueue():
    q = make_queue()
    id1 = await q.send({"x": 1}, dedup_id="order-42")
    id2 = await q.send({"x": 1}, dedup_id="order-42")
    # Both return the same (or equivalent) id, only one message queued
    assert q.depth() == 1


# ------------------------------------------------------------------ #
#  Delay messages                                                     #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_delayed_message_not_immediately_visible():
    q = make_queue()
    await q.send({"delayed": True}, delay_seconds=0.5)
    msgs = await q.receive()
    assert len(msgs) == 0   # not visible yet


@pytest.mark.asyncio
async def test_delayed_message_visible_after_delay():
    q = make_queue()
    await q.send({"delayed": True}, delay_seconds=0.1)
    await asyncio.sleep(0.15)
    msgs = await q.receive()
    assert len(msgs) == 1


# ------------------------------------------------------------------ #
#  WAL durability (crash recovery simulation)                        #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_wal_replay_restores_unacked_messages():
    with tempfile.TemporaryDirectory() as tmpdir:
        q1 = make_queue("durable", tmpdir=tmpdir)
        await q1.send({"data": "important"})
        await q1.send({"data": "also important"})
        # Simulate crash (close without acking)
        q1._wal.close()

        # Re-open from WAL
        q2 = make_queue("durable", tmpdir=tmpdir)
        assert q2.depth() == 2

@pytest.mark.asyncio
async def test_wal_replay_excludes_acked_messages():
    with tempfile.TemporaryDirectory() as tmpdir:
        q1 = make_queue("dur2", tmpdir=tmpdir)
        await q1.send({"x": 1})
        await q1.send({"x": 2})
        msgs = await q1.receive(max_messages=1)
        await q1.ack(msgs[0]["receipt_handle"])
        q1._wal.close()

        q2 = make_queue("dur2", tmpdir=tmpdir)
        assert q2.depth() == 1   # only unacked message


# ------------------------------------------------------------------ #
#  Batch operations                                                   #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_batch_receive():
    q = make_queue()
    for i in range(10):
        await q.send({"i": i})
    msgs = await q.receive(max_messages=5)
    assert len(msgs) == 5
    assert q.inflight_count() == 5
    assert q.depth() == 5
