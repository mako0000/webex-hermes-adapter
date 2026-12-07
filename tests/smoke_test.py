"""Smoke test: run WebexAdapter against a fake in-process Webex API.

Run with Hermes's interpreter so ``gateway.*`` imports resolve:
    <hermes-agent>/.venv/Scripts/python.exe tests/smoke_test.py
"""
import asyncio
import hashlib
import hmac
import importlib.util
import json
import os
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
HERMES_SRC = os.environ.get("HERMES_SRC") or str(
    Path(os.environ.get("LOCALAPPDATA", "")) / "hermes" / "hermes-agent")
sys.path.insert(0, HERMES_SRC)
os.environ["HERMES_HOME"] = tempfile.mkdtemp(prefix="webex-smoke-")

from aiohttp import web, ClientSession  # noqa: E402
from gateway.config import PlatformConfig  # noqa: E402

spec = importlib.util.spec_from_file_location("webex_adapter", HERE.parent / "webex" / "adapter.py")
mod = importlib.util.module_from_spec(spec)
sys.modules["webex_adapter"] = mod
spec.loader.exec_module(mod)

BOT = "BOT_ID"


class _Ctx:
    """Stands in for the plugin ctx: registers into the real platform registry, as the loader would."""
    def register_platform(self, **kw):
        from gateway.platform_registry import PlatformEntry, platform_registry
        platform_registry.register(PlatformEntry(**kw))


mod.register(_Ctx())
checks: list[tuple[str, bool]] = []


def check(name: str, ok: bool) -> None:
    checks.append((name, bool(ok)))
    print(("PASS " if ok else "FAIL ") + name)


class FakeWebex:
    def __init__(self):
        self.rooms = {}      # id -> {"type", "lastActivity"}
        self.messages = []   # dicts
        self.posts = []      # bodies POSTed to /messages
        self.webhooks = {}
        self.app = web.Application()
        r = self.app.router
        r.add_get("/people/me", self.me)
        r.add_get("/people/{pid}", self.person)
        r.add_get("/rooms", self.list_rooms)
        r.add_get("/rooms/{rid}", self.get_room)
        r.add_get("/messages", self.list_messages)
        r.add_get("/messages/{mid}", self.get_message)
        r.add_post("/messages", self.post_message)
        r.add_get("/webhooks", self.list_hooks)
        r.add_post("/webhooks", self.add_hook)
        r.add_delete("/webhooks/{wid}", self.del_hook)

    async def me(self, req):
        assert req.headers["Authorization"] == "Bearer tok"
        return web.json_response({"id": BOT, "displayName": "Hermes Bot"})

    async def person(self, req):
        return web.json_response({"id": req.match_info["pid"], "displayName": "Alice A"})

    async def list_rooms(self, req):
        return web.json_response({"items": [{"id": k, **v} for k, v in self.rooms.items()]})

    async def get_room(self, req):
        return web.json_response({"id": req.match_info["rid"], "title": "Team", "type": "group"})

    async def list_messages(self, req):
        rid = req.query["roomId"]
        items = [m for m in self.messages if m["roomId"] == rid]
        if req.query.get("mentionedPeople") == "me":
            items = [m for m in items if m.get("mentions_bot")]
        return web.json_response({"items": list(reversed(items))})

    async def get_message(self, req):
        for m in self.messages:
            if m["id"] == req.match_info["mid"]:
                return web.json_response(m)
        return web.json_response({"message": "nf"}, status=404)

    async def post_message(self, req):
        body = await req.json()
        self.posts.append(body)
        return web.json_response({"id": f"sent{len(self.posts)}"})

    async def list_hooks(self, req):
        return web.json_response({"items": [{"id": k, **v} for k, v in self.webhooks.items()]})

    async def add_hook(self, req):
        body = await req.json()
        wid = f"hook{len(self.webhooks) + 1}"
        self.webhooks[wid] = body
        return web.json_response({"id": wid})

    async def del_hook(self, req):
        self.webhooks.pop(req.match_info["wid"], None)
        return web.Response(status=204)


def make_adapter(api_url: str, **extra):
    cfg = PlatformConfig(enabled=True, extra={"token": "tok", "api_url": api_url, **extra})
    adapter = mod.WebexAdapter(cfg)
    adapter.events = []

    async def capture(event):
        adapter.events.append(event)
    adapter.handle_message = capture
    return adapter


async def wait_for(pred, timeout=8.0):
    end = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < end:
        if pred():
            return True
        await asyncio.sleep(0.1)
    return False


async def main():
    fake = FakeWebex()
    runner = web.AppRunner(fake.app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    api = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"

    # --- polling mode -------------------------------------------------
    fake.rooms["dm1"] = {"type": "direct", "lastActivity": "2000-01-01T00:00:00.000Z"}
    fake.rooms["grp1"] = {"type": "group", "lastActivity": "2000-01-01T00:00:00.000Z"}
    fake.messages.append({"id": "old", "roomId": "dm1", "roomType": "direct", "personId": "P1",
                          "personEmail": "alice@example.com", "text": "ancient",
                          "created": "2000-01-01T00:00:00.000Z"})
    adapter = make_adapter(api, poll_interval=1)
    check("connect (polling)", await adapter.connect())
    check("bot identity learned", adapter._bot_id == BOT and adapter._bot_name == "Hermes Bot")
    future = "2999-01-01T00:00:00.000Z"
    fake.messages += [
        {"id": "m1", "roomId": "dm1", "roomType": "direct", "personId": "P1", "personEmail": "Alice@Example.com",
         "text": "hello dm", "created": future},
        {"id": "own", "roomId": "dm1", "roomType": "direct", "personId": BOT, "personEmail": "hermes@webex.bot",
         "text": "echo", "created": future},
        {"id": "m2", "roomId": "grp1", "roomType": "group", "personId": "P1", "personEmail": "alice@example.com",
         "text": "Hermes Bot /status", "mentions_bot": True, "created": future},
    ]
    fake.rooms["dm1"]["lastActivity"] = future
    fake.rooms["grp1"]["lastActivity"] = future
    check("polling delivers new messages", await wait_for(lambda: len(adapter.events) >= 2))
    await asyncio.sleep(2.5)  # extra polls must not replay anything
    by_id = {e.message_id: e for e in adapter.events}
    check("exactly two events (no old, no own, no replay)", sorted(by_id) == ["m1", "m2"])
    check("dm text + email user id", by_id["m1"].text == "hello dm" and by_id["m1"].source.user_id == "alice@example.com")
    check("dm chat_type", by_id["m1"].source.chat_type == "dm")
    check("group mention stripped + command typed",
          by_id["m2"].text == "/status" and by_id["m2"].message_type.name == "COMMAND")
    check("group chat_type", by_id["m2"].source.chat_type == "group")
    check("display name resolved", by_id["m1"].source.user_name == "Alice A")

    # --- outbound -----------------------------------------------------
    res = await adapter.send("grp1", "hi", metadata={"thread_id": "root1"})
    check("send ok + threaded parentId", res.success and fake.posts[-1] == {
        "roomId": "grp1", "markdown": "hi", "parentId": "root1"})
    res = await adapter.send("bob@example.com", "dm by email")
    check("email target -> toPersonEmail", fake.posts[-1].get("toPersonEmail") == "bob@example.com")
    before = len(fake.posts)
    big = ("Привет мир! " * 1500)  # ~2-byte chars, well over one message
    res = await adapter.send("grp1", big)
    sent = fake.posts[before:]
    check("long message chunked", res.success and len(sent) > 1)
    check("every chunk <= 7439 bytes", all(len(p["markdown"].encode()) <= 7439 for p in sent))
    info = await adapter.get_chat_info("grp1")
    check("get_chat_info", info == {"name": "Team", "type": "group"})
    await adapter.disconnect()

    # --- webhook mode -------------------------------------------------
    fake.messages.append({"id": "w1", "roomId": "dm1", "roomType": "direct", "personId": "P2",
                          "personEmail": "carol@example.com", "text": "via webhook", "created": future})
    adapter = make_adapter(api, webhook_url="https://public.example/hooks/webex", webhook_port=18646,
                           webhook_secret="s3cret")
    check("connect (webhook)", await adapter.connect())
    check("webhook registered", len(fake.webhooks) == 1 and
          list(fake.webhooks.values())[0]["targetUrl"] == "https://public.example/hooks/webex" and
          list(fake.webhooks.values())[0]["secret"] == "s3cret")
    payload = json.dumps({"resource": "messages", "event": "created",
                          "data": {"id": "w1", "roomId": "dm1", "personId": "P2"}}).encode()
    good = hmac.new(b"s3cret", payload, hashlib.sha1).hexdigest()
    async with ClientSession() as s:
        url = "http://127.0.0.1:18646/hooks/webex"
        r_bad = await s.post(url, data=payload, headers={"X-Spark-Signature": "deadbeef"})
        r_none = await s.post(url, data=payload)
        check("bad/missing signature -> 401", r_bad.status == 401 and r_none.status == 401)
        await asyncio.sleep(0.5)
        check("unsigned payload not dispatched", not adapter.events)
        r_ok = await s.post(url, data=payload, headers={"X-Spark-Signature": good})
        check("good signature -> 200", r_ok.status == 200)
        await s.post(url, data=payload, headers={"X-Spark-Signature": good})  # redelivery
    check("webhook delivers event", await wait_for(lambda: len(adapter.events) >= 1))
    await asyncio.sleep(0.5)
    check("redelivery deduplicated", len(adapter.events) == 1 and adapter.events[0].text == "via webhook")
    await adapter.disconnect()
    check("webhook deleted on disconnect", not fake.webhooks)

    # --- standalone send ----------------------------------------------
    r = await mod._standalone_send(PlatformConfig(enabled=True, extra={"token": "tok", "api_url": api}),
                                   "grp1", "cron says hi")
    check("standalone send", r.get("success") and fake.posts[-1]["markdown"] == "cron says hi")

    await runner.cleanup()
    failed = [n for n, ok in checks if not ok]
    print(f"\n{len(checks) - len(failed)}/{len(checks)} checks passed")
    return 1 if failed else 0


sys.exit(asyncio.run(main()))
