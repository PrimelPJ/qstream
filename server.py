"""
qstream/server.py

HTTP server exposing qstream as a REST API.
Implements long-polling, batch operations, and consumer group management.

Endpoints:
  POST   /queues                          -> create queue
  GET    /queues                          -> list queues
  GET    /queues/{name}/metrics           -> queue metrics
  POST   /queues/{name}/messages          -> send message(s)
  GET    /queues/{name}/messages          -> receive (long poll)
  DELETE /queues/{name}/messages/{rh}     -> ack (receipt handle)
  POST   /queues/{name}/messages/{rh}/nack -> nack
  PATCH  /queues/{name}/messages/{rh}     -> change visibility
"""

import asyncio
import logging
import json
from aiohttp import web
from queue import Queue, QueueConfig

logger = logging.getLogger("qstream.server")


class QStreamServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 4000):
        self.host = host
        self.port = port
        self._queues: dict[str, Queue] = {}
        self._app = web.Application()
        self._setup_routes()

    def _setup_routes(self):
        r = self._app.router
        r.add_post("/queues", self._create_queue)
        r.add_get("/queues", self._list_queues)
        r.add_get("/queues/{name}/metrics", self._queue_metrics)
        r.add_post("/queues/{name}/messages", self._send_messages)
        r.add_get("/queues/{name}/messages", self._receive_messages)
        r.add_delete("/queues/{name}/messages/{rh}", self._ack)
        r.add_post("/queues/{name}/messages/{rh}/nack", self._nack)
        r.add_patch("/queues/{name}/messages/{rh}", self._change_visibility)

    async def start(self):
        runner = web.AppRunner(self._app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        logger.info(f"qstream server on {self.host}:{self.port}")

    # ------------------------------------------------------------------ #
    #  Queue management                                                   #
    # ------------------------------------------------------------------ #

    async def _create_queue(self, req: web.Request) -> web.Response:
        body = await req.json()
        name = body.get("name")
        if not name:
            return web.json_response({"error": "name required"}, status=400)
        if name in self._queues:
            return web.json_response({"error": "queue exists"}, status=409)

        dlq_name = body.get("dlq")
        dlq = self._queues.get(dlq_name) if dlq_name else None

        cfg = QueueConfig(
            name=name,
            visibility_timeout=body.get("visibility_timeout", 30),
            max_receive_count=body.get("max_receive_count", 5),
            dlq_name=dlq_name,
        )
        q = Queue(cfg, dlq=dlq)
        self._queues[name] = q
        return web.json_response({"name": name, "created": True}, status=201)

    async def _list_queues(self, req: web.Request) -> web.Response:
        return web.json_response({
            "queues": [
                {"name": n, **q.metrics()}
                for n, q in self._queues.items()
            ]
        })

    async def _queue_metrics(self, req: web.Request) -> web.Response:
        q = self._get_queue(req)
        if isinstance(q, web.Response):
            return q
        return web.json_response(q.metrics())

    # ------------------------------------------------------------------ #
    #  Message operations                                                 #
    # ------------------------------------------------------------------ #

    async def _send_messages(self, req: web.Request) -> web.Response:
        q = self._get_queue(req)
        if isinstance(q, web.Response):
            return q
        body = await req.json()
        # Accept single message or array
        messages = body if isinstance(body, list) else [body]
        ids = []
        for m in messages:
            mid = await q.send(
                body=m.get("body", m),
                priority=m.get("priority", 5),
                delay_seconds=m.get("delay_seconds", 0),
                attributes=m.get("attributes"),
                dedup_id=m.get("dedup_id"),
            )
            ids.append(mid)
        return web.json_response({"message_ids": ids, "count": len(ids)})

    async def _receive_messages(self, req: web.Request) -> web.Response:
        q = self._get_queue(req)
        if isinstance(q, web.Response):
            return q
        params = req.rel_url.query
        max_msgs = int(params.get("max_messages", 1))
        wait = float(params.get("wait_seconds", 0))
        consumer = params.get("consumer", "default")
        messages = await q.receive(max_messages=max_msgs,
                                    wait_seconds=wait,
                                    consumer_id=consumer)
        return web.json_response({"messages": messages, "count": len(messages)})

    async def _ack(self, req: web.Request) -> web.Response:
        q = self._get_queue(req)
        if isinstance(q, web.Response):
            return q
        rh = req.match_info["rh"]
        ok = await q.ack(rh)
        return web.json_response({"ok": ok}, status=200 if ok else 404)

    async def _nack(self, req: web.Request) -> web.Response:
        q = self._get_queue(req)
        if isinstance(q, web.Response):
            return q
        rh = req.match_info["rh"]
        body = await req.json()
        ok = await q.nack(rh,
                           requeue=body.get("requeue", True),
                           delay=body.get("delay", 0))
        return web.json_response({"ok": ok}, status=200 if ok else 404)

    async def _change_visibility(self, req: web.Request) -> web.Response:
        q = self._get_queue(req)
        if isinstance(q, web.Response):
            return q
        rh = req.match_info["rh"]
        body = await req.json()
        ok = await q.change_visibility(rh, body.get("visibility_timeout", 30))
        return web.json_response({"ok": ok}, status=200 if ok else 404)

    def _get_queue(self, req: web.Request):
        name = req.match_info["name"]
        q = self._queues.get(name)
        if q is None:
            return web.json_response({"error": f"queue '{name}' not found"}, status=404)
        return q
