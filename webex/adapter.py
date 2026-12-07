"""Cisco Webex gateway adapter: Webex REST API v1 over aiohttp (no Webex SDK).

Inbound transport (chosen at connect time):
    * webhook  - WEBEX_WEBHOOK_URL is set. A local aiohttp listener is started, a ``messages/created``
                 webhook is (re)registered with an HMAC secret, and every delivery is signature-checked.
    * polling  - no public URL. The bot's most recently active rooms are polled for new messages.

Webex only shows a bot the messages that @mention it in group rooms (all messages in direct rooms), so no
extra mention gating is needed here: the leading mention is simply stripped from the text.

Environment variables:
    WEBEX_BOT_TOKEN           Bot access token (required)
    WEBEX_ALLOWED_USERS       Comma-separated sender e-mail addresses
    WEBEX_ALLOW_ALL_USERS     true = no allowlist (dev only)
    WEBEX_HOME_CHANNEL        Room id (or user e-mail) for cron/notification delivery
    WEBEX_WEBHOOK_URL         Public URL of the webhook listener (unset = polling mode)
    WEBEX_WEBHOOK_SECRET      Shared HMAC secret (random per process when unset)
    WEBEX_WEBHOOK_HOST/PORT   Listener bind address (default 127.0.0.1:8646)
    WEBEX_POLL_INTERVAL       Seconds between polls (default 4)
    WEBEX_REPLY_MODE          "thread" starts a thread for each top-level group message (default: off)
    WEBEX_API_URL             API base override (default https://webexapis.com/v1)
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import json
import logging
import mimetypes
import re
import secrets
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import unquote, urlparse

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    SendResult,
    cache_audio_from_bytes_async,
    cache_document_from_bytes_async,
    cache_image_from_bytes_async,
    gateway_trust_env,
    read_httpx_body_with_limit,
    resolve_channel_prompt,
)
from gateway.platforms.event import MessageEvent, MessageType
from gateway.platforms.helpers import MessageDeduplicator, cancel_task
from gateway.platforms._shared import (
    extra_or_secret as _extra_or_secret,
    get_scoped_secret as _get_scoped_secret,
    seed_extra_from_env as _seed_extra_from_env,
    send_error,
)

logger = logging.getLogger(__name__)

_Metadata = Optional[Dict[str, Any]]

DEFAULT_API_URL = "https://webexapis.com/v1"
# Webex rejects a message body over 7439 bytes; measure bytes, not characters, and leave headroom.
MAX_MESSAGE_BYTES = 7000
_DEFAULT_WEBHOOK_PORT = 8646
_DEFAULT_POLL_INTERVAL = 4.0
_WEBHOOK_NAME_PREFIX = "hermes-webex"
_ROOMS_PER_POLL = 100
_MESSAGES_PER_ROOM = 20
_TRUTHY = {"1", "true", "yes", "on"}
_MEDIA_MSG_TYPES = (("image/", MessageType.PHOTO), ("audio/", MessageType.VOICE))
_INBOUND_CACHE_EXT = {"image/": ".png", "audio/": ".ogg"}


def _byte_len(text: str) -> int:
    return len(text.encode("utf-8"))


def _truthy(value: Any) -> bool:
    return str(value).strip().lower() in _TRUTHY


def _csv_set(raw: Any) -> set:
    items = raw if isinstance(raw, (list, tuple, set)) else str(raw or "").split(",")
    return {str(i).strip().lower() for i in items if str(i).strip()}


def _decode_webex_id(identifier: str) -> str:
    """Webex ids are url-safe base64 of ``ciscospark://<cluster>/<TYPE>/<uuid>``; '' when not decodable."""
    try:
        padded = identifier + "=" * (-len(identifier) % 4)
        return base64.urlsafe_b64decode(padded).decode("utf-8", "replace")
    except Exception:
        return ""


def _target_fields(chat_id: str) -> dict:
    """Map a Hermes chat id onto the Webex ``/messages`` destination field."""
    chat_id = (chat_id or "").strip()
    if "@" in chat_id:
        return {"toPersonEmail": chat_id}
    if "/PEOPLE/" in _decode_webex_id(chat_id):
        return {"toPersonId": chat_id}
    return {"roomId": chat_id}


def _iso_now_ms(when: Optional[datetime] = None) -> str:
    when = when or datetime.now(timezone.utc)
    return when.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _token_and_api(config) -> tuple[str, str]:
    extra = getattr(config, "extra", None) or {}
    token = (getattr(config, "token", None)
             or _extra_or_secret(extra, "token", "WEBEX_BOT_TOKEN", ""))
    api = _extra_or_secret(extra, "api_url", "WEBEX_API_URL", DEFAULT_API_URL)
    return str(token or "").strip(), str(api).rstrip("/")


def check_requirements() -> bool:
    try:
        import aiohttp  # noqa: F401
        return True
    except ImportError:
        logger.warning("Webex: aiohttp not installed")
        return False


def validate_config(config) -> bool:
    token, _ = _token_and_api(config)
    if not token:
        logger.debug("Webex: WEBEX_BOT_TOKEN not set")
        return False
    return True


def _is_api_host(url: str, api_base: str) -> bool:
    """Only send the bearer token to the Webex API host (file URLs come from message payloads)."""
    try:
        host = (urlparse(url).hostname or "").lower()
        api_host = (urlparse(api_base).hostname or "").lower()
    except ValueError:
        return False
    return urlparse(url).scheme == "https" and bool(host) and (host == api_host or host.endswith(".webexapis.com"))


class WebexAdapter(BasePlatformAdapter):
    """Gateway adapter for Cisco Webex (bot account)."""

    splits_long_messages = True  # send() chunks via truncate_message(MAX_MESSAGE_BYTES, byte length)

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform("webex"))
        extra = config.extra or {}
        self._token, self._api_base = _token_and_api(config)
        self._webhook_url = str(_extra_or_secret(extra, "webhook_url", "WEBEX_WEBHOOK_URL", "")).strip()
        self._webhook_secret = str(_extra_or_secret(extra, "webhook_secret", "WEBEX_WEBHOOK_SECRET", "")).strip()
        self._webhook_host = str(_extra_or_secret(extra, "webhook_host", "WEBEX_WEBHOOK_HOST", "127.0.0.1"))
        try:
            self._webhook_port = int(_extra_or_secret(extra, "webhook_port", "WEBEX_WEBHOOK_PORT",
                                                      _DEFAULT_WEBHOOK_PORT))
        except (TypeError, ValueError):
            self._webhook_port = _DEFAULT_WEBHOOK_PORT
        try:
            self._poll_interval = max(1.0, float(_extra_or_secret(extra, "poll_interval", "WEBEX_POLL_INTERVAL",
                                                                  _DEFAULT_POLL_INTERVAL)))
        except (TypeError, ValueError):
            self._poll_interval = _DEFAULT_POLL_INTERVAL
        self._reply_mode = str(_extra_or_secret(extra, "reply_mode", "WEBEX_REPLY_MODE", "off")).strip().lower()

        self._bot_id = ""
        self._bot_name = ""
        self._session: Any = None  # aiohttp.ClientSession
        self._runner: Any = None  # aiohttp.web.AppRunner
        self._webhook_id: Optional[str] = None
        self._poll_task: Optional[asyncio.Task] = None
        self._tasks: set[asyncio.Task] = set()
        self._closing = False
        self._dedup = MessageDeduplicator()
        self._people_cache: dict[str, str] = {}
        # polling state
        self._started_iso = ""
        self._room_activity: dict[str, str] = {}
        self._room_cursor: dict[str, str] = {}

    # ------------------------------------------------------------------ HTTP

    def _auth_header(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"}

    async def _request(self, method: str, path: str, *, params: Optional[dict] = None,
                       json_body: Optional[dict] = None, form: Any = None, timeout: float = 30.0,
                       ) -> tuple[int, Any, Any]:
        """One API call. Returns ``(status, parsed_json_or_text, headers)``; status 0 = transport failure."""
        import aiohttp
        if ".." in path:
            logger.error("Webex: path traversal blocked: %s", path)
            return 0, {"message": "bad path"}, {}
        kwargs: dict[str, Any] = {"headers": self._auth_header(), "timeout": aiohttp.ClientTimeout(total=timeout)}
        if params:
            kwargs["params"] = params
        if json_body is not None:
            kwargs["json"] = json_body
        if form is not None:
            kwargs["data"] = form
        try:
            async with self._session.request(method, f"{self._api_base}/{path.lstrip('/')}", **kwargs) as resp:
                raw = await resp.text()
                try:
                    body: Any = json.loads(raw) if raw else {}
                except ValueError:
                    body = raw
                if resp.status >= 400:
                    logger.warning("Webex API %s %s -> %s: %s", method, path, resp.status,
                                   (raw or "")[:200])  # health: allow HX017 -- server error body, not a message
                return resp.status, body, resp.headers
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            logger.warning("Webex API %s %s network error: %s", method, path, exc)
            return 0, {"message": str(exc)}, {}

    @staticmethod
    def _send_result(status: int, body: Any, headers: Any, fallback: str) -> SendResult:
        if 200 <= status < 300 and isinstance(body, dict) and body.get("id"):
            return SendResult(success=True, message_id=str(body["id"]), raw_response=body)
        message = (body.get("message") if isinstance(body, dict) else str(body)) or fallback
        retry_after: Optional[float] = None
        if status == 429:
            with contextlib.suppress(TypeError, ValueError):
                retry_after = float(headers.get("Retry-After"))
        return SendResult(success=False, error=f"Webex {status or 'network'}: {message}",
                          retryable=status in (0, 429) or status >= 500, retry_after=retry_after)

    # ------------------------------------------------------------ lifecycle

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        import aiohttp
        if not self._token:
            logger.error("Webex: WEBEX_BOT_TOKEN not configured")
            return False
        self._closing = False
        self._session = aiohttp.ClientSession(trust_env=gateway_trust_env())
        status, me, headers = await self._request("GET", "people/me")
        if status != 200 or not isinstance(me, dict) or not me.get("id"):
            logger.error("Webex: authentication failed (HTTP %s) - check WEBEX_BOT_TOKEN", status)
            await self._session.close()
            self._session = None
            return False
        self._bot_id = me["id"]
        self._bot_name = (me.get("displayName") or "").strip()
        if not self._acquire_platform_lock("webex-bot-token", self._bot_id, f"Webex bot {self._bot_name}"):
            await self._session.close()
            self._session = None
            return False
        logger.info("Webex: authenticated as %s (%s)", self._bot_name, self._bot_id)

        # Anchor "now" on Webex's own clock so local clock skew can't drop or replay messages.
        server_now = datetime.now(timezone.utc)
        with contextlib.suppress(Exception):
            server_now = parsedate_to_datetime(headers.get("Date"))
        self._started_iso = _iso_now_ms(server_now)

        try:
            if self._webhook_url:
                await self._start_webhook()
            else:
                logger.info("Webex: WEBEX_WEBHOOK_URL not set - polling every %.0fs", self._poll_interval)
                self._poll_task = asyncio.create_task(self._poll_loop())
        except Exception as exc:
            logger.error("Webex: failed to start inbound transport: %s", exc)
            await self._teardown()
            return False
        self._mark_connected()
        self._wire_plugin_handlers(None)
        return True

    async def disconnect(self) -> None:
        self._closing = True
        await self._teardown()
        self._mark_disconnected()
        logger.info("Webex: disconnected")

    async def _teardown(self) -> None:
        await cancel_task(self._poll_task)
        self._poll_task = None
        for task in list(self._tasks):
            task.cancel()
        self._tasks.clear()
        if self._webhook_id and self._session and not self._session.closed:
            await self._request("DELETE", f"webhooks/{self._webhook_id}")
        self._webhook_id = None
        if self._runner:
            with contextlib.suppress(Exception):
                await self._runner.cleanup()
            self._runner = None
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None
        self._release_platform_lock()

    # -------------------------------------------------------------- webhook

    async def _start_webhook(self) -> None:
        from aiohttp import web
        if not self._webhook_secret:
            # Per-process secret: safe because we delete and re-create our webhook on every start.
            self._webhook_secret = secrets.token_hex(24)
        path = urlparse(self._webhook_url).path or "/"
        app = web.Application(client_max_size=1024 * 1024)
        app.router.add_post(path, self._handle_webhook)
        app.router.add_get("/health", lambda _r: web.Response(text="ok"))
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        await web.TCPSite(self._runner, self._webhook_host, self._webhook_port).start()
        logger.info("Webex: webhook listener on %s:%s%s", self._webhook_host, self._webhook_port, path)
        await self._register_webhook()

    async def _register_webhook(self) -> None:
        name = f"{_WEBHOOK_NAME_PREFIX}-{self._bot_id[-8:]}"
        status, body, _ = await self._request("GET", "webhooks", params={"max": 100})
        if status == 200:
            for hook in (body or {}).get("items", []):  # stale hooks from a previous run / crash
                if hook.get("name") == name:
                    await self._request("DELETE", f"webhooks/{hook['id']}")
        status, body, _ = await self._request("POST", "webhooks", json_body={
            "name": name, "targetUrl": self._webhook_url, "resource": "messages", "event": "created",
            "secret": self._webhook_secret})
        if status not in (200, 201) or not isinstance(body, dict) or not body.get("id"):
            raise RuntimeError(f"webhook registration failed (HTTP {status}): {body}")
        self._webhook_id = body["id"]
        logger.info("Webex: webhook %s registered -> %s", self._webhook_id, self._webhook_url)

    async def _handle_webhook(self, request):
        from aiohttp import web
        raw = await request.read()
        signature = request.headers.get("X-Spark-Signature", "")
        expected = hmac.new(self._webhook_secret.encode(), raw, hashlib.sha1).hexdigest()
        if not signature or not hmac.compare_digest(signature.lower(), expected):
            logger.warning("Webex: webhook rejected (bad signature)")
            return web.Response(status=401, text="bad signature")
        try:
            payload = json.loads(raw)
        except ValueError:
            return web.Response(status=400, text="bad json")
        data = payload.get("data") or {}
        if (payload.get("resource") == "messages" and payload.get("event") == "created"
                and data.get("id") and data.get("personId") != self._bot_id):
            self._spawn(self._process_message_id(data["id"]))
        return web.Response(text="ok")  # ack fast; Webex disables hooks that time out

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _process_message_id(self, message_id: str) -> None:
        if self._dedup.is_duplicate(message_id):
            return
        status, msg, _ = await self._request("GET", f"messages/{message_id}")
        if status != 200 or not isinstance(msg, dict):
            return
        try:
            await self._dispatch(msg)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Webex: error handling message %s", message_id)

    # -------------------------------------------------------------- polling

    async def _poll_loop(self) -> None:
        while not self._closing:
            try:
                await self._poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Webex: poll failed")
            await asyncio.sleep(self._poll_interval)

    async def _poll_once(self) -> None:
        status, body, _ = await self._request(
            "GET", "rooms", params={"sortBy": "lastactivity", "max": _ROOMS_PER_POLL})
        if status != 200 or not isinstance(body, dict):
            return
        for room in body.get("items", []):
            rid, activity = room.get("id"), room.get("lastActivity") or ""
            if not rid or not activity:
                continue
            if rid not in self._room_cursor:  # first sight: only what happened after we started
                self._room_cursor[rid] = self._started_iso
                self._room_activity[rid] = self._started_iso
            if activity <= self._room_activity[rid]:
                continue
            self._room_activity[rid] = activity
            params: dict[str, Any] = {"roomId": rid, "max": _MESSAGES_PER_ROOM}
            if room.get("type") == "group":
                params["mentionedPeople"] = "me"  # bots may only read group messages that mention them
            m_status, m_body, _ = await self._request("GET", "messages", params=params)
            if m_status != 200 or not isinstance(m_body, dict):
                continue
            cursor = self._room_cursor[rid]
            fresh = sorted((m for m in m_body.get("items", []) if (m.get("created") or "") > cursor),
                           key=lambda m: m.get("created") or "")
            for msg in fresh:
                self._room_cursor[rid] = max(self._room_cursor[rid], msg.get("created") or "")
                if msg.get("personId") == self._bot_id or self._dedup.is_duplicate(msg.get("id", "")):
                    continue
                try:
                    await self._dispatch(msg)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Webex: error handling message %s", msg.get("id"))

    # -------------------------------------------------------------- inbound

    async def _display_name(self, person_id: str, fallback: str) -> str:
        if person_id in self._people_cache:
            return self._people_cache[person_id]
        status, body, _ = await self._request("GET", f"people/{person_id}")
        name = (body.get("displayName") if status == 200 and isinstance(body, dict) else "") or fallback
        if len(self._people_cache) > 1000:
            self._people_cache.clear()
        self._people_cache[person_id] = name
        return name

    def _strip_mention(self, text: str) -> str:
        """Group messages arrive as '<bot display name> <message>': drop the leading mention."""
        name = self._bot_name
        if name:
            for candidate in (name, re.sub(r"\s*\(bot\)\s*$", "", name, flags=re.I)):
                if candidate and text.lower().startswith(candidate.lower()):
                    return text[len(candidate):].lstrip(" ,:; \n")
        return text

    async def _download_attachments(self, urls: List[str]) -> Tuple[List[str], List[str]]:
        import aiohttp
        media_urls: List[str] = []
        media_types: List[str] = []
        cachers = {"image/": cache_image_from_bytes_async, "audio/": cache_audio_from_bytes_async}
        for url in urls:
            if not _is_api_host(url, self._api_base):
                logger.warning("Webex: refusing to fetch attachment from non-Webex host")
                continue
            try:
                async with self._session.get(url, headers=self._auth_header(),
                                             timeout=aiohttp.ClientTimeout(total=60)) as resp:
                    if resp.status >= 400:
                        logger.warning("Webex: attachment download failed: HTTP %s", resp.status)
                        continue
                    mime = (resp.headers.get("Content-Type") or "application/octet-stream").split(";")[0].strip()
                    disposition = resp.headers.get("Content-Disposition", "")
                    found = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";]+)"?', disposition, flags=re.I)
                    fname = Path(unquote(found.group(1))).name if found else "attachment"
                    data = await read_httpx_body_with_limit(
                        resp, media_type="attachment", body=resp.content.iter_chunked(65536))
                prefix = next((p for p in cachers if mime.startswith(p)), None)
                if prefix:
                    suffix = Path(fname).suffix or mimetypes.guess_extension(mime) or _INBOUND_CACHE_EXT[prefix]
                    media_urls.append(await cachers[prefix](data, suffix))
                else:
                    media_urls.append(await cache_document_from_bytes_async(data, fname))
                media_types.append(mime)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Webex: error downloading attachment: %s", exc)
        return media_urls, media_types

    async def _dispatch(self, msg: dict) -> None:
        """Turn one Webex message resource into a MessageEvent."""
        sender_id = msg.get("personId") or ""
        message_id = msg.get("id") or ""
        room_id = msg.get("roomId") or ""
        if not (sender_id and message_id and room_id) or sender_id == self._bot_id:
            return
        email = (msg.get("personEmail") or "").lower()
        is_dm = msg.get("roomType") == "direct"
        chat_type = "dm" if is_dm else "group"
        text = msg.get("text")
        if text is None:
            text = msg.get("markdown") or ""
        if not is_dm:
            text = self._strip_mention(text)
        text = text.strip()

        thread_id = msg.get("parentId") or None
        if not thread_id and not is_dm and self._reply_mode == "thread":
            thread_id = message_id

        is_bot = email.endswith("@webex.bot")
        user_id = email or sender_id
        files = msg.get("files") or []
        media_urls: List[str] = []
        media_types: List[str] = []
        # The download spends the bot's token and disk on a sender-chosen file: only an explicit True allows it.
        if files and self._is_sender_authorized(user_id, chat_type, room_id, is_bot=is_bot,
                                                thread_id=thread_id) is True:
            media_urls, media_types = await self._download_attachments(files)
        if not text and not media_urls:
            return

        if text.startswith("/"):
            msg_type = MessageType.COMMAND
        elif media_types:
            msg_type = next((mt for prefix, mt in _MEDIA_MSG_TYPES if any(m.startswith(prefix) for m in media_types)),
                            MessageType.DOCUMENT)
        else:
            msg_type = MessageType.TEXT

        source = self.build_source(
            chat_id=room_id, chat_type=chat_type, user_id=user_id,
            user_name=await self._display_name(sender_id, email or sender_id), user_id_alt=sender_id,
            thread_id=thread_id, message_id=message_id, is_bot=is_bot)
        await self.handle_message(MessageEvent(
            text=text, message_type=msg_type, source=source, raw_message=msg, message_id=message_id,
            media_urls=media_urls, media_types=media_types,
            channel_prompt=resolve_channel_prompt(self.config.extra, room_id, None)))

    # ------------------------------------------------------------- outbound

    def _message_body(self, chat_id: str, content: str, reply_to: Optional[str], metadata: _Metadata) -> dict:
        body: dict[str, Any] = {**_target_fields(chat_id), "markdown": content}
        parent = isinstance(metadata, dict) and (metadata.get("thread_id") or metadata.get("root_id"))
        if parent:
            body["parentId"] = str(parent)
        return body

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                   metadata: _Metadata = None) -> SendResult:
        if not content:
            return SendResult(success=True)
        result = SendResult(success=True)
        sent_ids: list[str] = []
        for chunk in self.truncate_message(self.format_message(content), MAX_MESSAGE_BYTES, _byte_len):
            status, body, headers = await self._request(
                "POST", "messages", json_body=self._message_body(chat_id, chunk, reply_to, metadata))
            result = self._send_result(status, body, headers, "Failed to create message")
            if not result.success:
                break
            sent_ids.append(result.message_id)
        if result.success and len(sent_ids) > 1:
            result.continuation_message_ids = tuple(sent_ids[:-1])
        return result

    async def edit_message(self, chat_id: str, message_id: str, content: str, *, finalize: bool = False) -> SendResult:
        first = self.truncate_message(self.format_message(content), MAX_MESSAGE_BYTES, _byte_len)[0]
        status, body, headers = await self._request(
            "PUT", f"messages/{message_id}", json_body={"roomId": chat_id, "markdown": first})
        return self._send_result(status, body, headers, "Failed to edit message")

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        if "@" in chat_id or "/PEOPLE/" in _decode_webex_id(chat_id):
            return {"name": chat_id, "type": "dm"}
        status, body, _ = await self._request("GET", f"rooms/{chat_id}")
        if status != 200 or not isinstance(body, dict):
            return {"name": chat_id, "type": "group"}
        return {"name": body.get("title") or chat_id, "type": "dm" if body.get("type") == "direct" else "group"}

    async def send_image(self, chat_id: str, image_url: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        body = self._message_body(chat_id, caption or "", reply_to, metadata)
        if not caption:
            body.pop("markdown")
        body["files"] = [image_url]  # Webex fetches public URLs itself
        status, resp, headers = await self._request("POST", "messages", json_body=body)
        return self._send_result(status, resp, headers, "Failed to send image")

    async def _send_local_file(self, chat_id: str, path: str, caption: Optional[str], reply_to: Optional[str],
                               file_name: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        import aiohttp
        file_path = Path(path)
        try:
            data = await asyncio.to_thread(file_path.read_bytes)
        except OSError as exc:
            return SendResult(success=False, error=f"Cannot read {path}: {exc}")
        name = file_name or file_path.name
        form = aiohttp.FormData()
        for key, value in self._message_body(chat_id, caption or "", reply_to, metadata).items():
            if key == "markdown" and not value:
                continue
            form.add_field(key, str(value))
        form.add_field("files", data, filename=name,
                       content_type=mimetypes.guess_type(name)[0] or "application/octet-stream")
        status, resp, headers = await self._request("POST", "messages", form=form, timeout=120.0)
        return self._send_result(status, resp, headers, "Failed to upload file")

    async def send_image_file(self, chat_id: str, image_path: str, caption: Optional[str] = None,
                              reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        return await self._send_local_file(chat_id, image_path, caption, reply_to, metadata=metadata)

    async def send_document(self, chat_id: str, file_path: str, caption: Optional[str] = None,
                            file_name: Optional[str] = None, reply_to: Optional[str] = None,
                            metadata: _Metadata = None) -> SendResult:
        return await self._send_local_file(chat_id, file_path, caption, reply_to, file_name, metadata)

    async def send_voice(self, chat_id: str, audio_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None, **kwargs: Any) -> SendResult:
        return await self._send_local_file(chat_id, audio_path, caption, reply_to, metadata=metadata)

    async def send_video(self, chat_id: str, video_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        return await self._send_local_file(chat_id, video_path, caption, reply_to, metadata=metadata)


# --- out-of-process delivery (cron / send_message without a live adapter) ---

async def _standalone_send(pconfig, chat_id: str, message: str, *, thread_id: Optional[str] = None,
                           media_files: Optional[list] = None, force_document: bool = False) -> dict[str, Any]:
    try:
        import aiohttp
    except ImportError:
        return send_error("aiohttp not installed. Run: pip install aiohttp")
    token, api = _token_and_api(pconfig)
    if not token:
        return send_error("Webex standalone send: WEBEX_BOT_TOKEN must be set")
    target = chat_id or str(((getattr(pconfig, "home_channel", None) or {}) or {}).get("chat_id", ""))
    if not target:
        return send_error("Webex standalone send: no chat_id and no WEBEX_HOME_CHANNEL")
    headers = {"Authorization": f"Bearer {token}"}
    last_id = ""
    try:
        async with aiohttp.ClientSession(trust_env=gateway_trust_env()) as session:
            async def post(**kw) -> Any:
                async with session.post(f"{api}/messages", headers=headers,
                                        timeout=aiohttp.ClientTimeout(total=120), **kw) as resp:
                    raw = await resp.text()
                    if resp.status >= 400:
                        raise RuntimeError(f"HTTP {resp.status}: {raw[:200]}")
                    return json.loads(raw)

            base = _target_fields(target)
            if thread_id:
                base["parentId"] = str(thread_id)
            for chunk in WebexAdapter.truncate_message(message or "", MAX_MESSAGE_BYTES, _byte_len):
                if chunk:
                    last_id = (await post(json={**base, "markdown": chunk})).get("id", last_id)
            for media in media_files or []:
                path = media[0] if isinstance(media, (tuple, list)) else media
                form = aiohttp.FormData()
                for key, value in base.items():
                    form.add_field(key, str(value))
                form.add_field("files", Path(path).read_bytes(), filename=Path(path).name,
                               content_type=mimetypes.guess_type(str(path))[0] or "application/octet-stream")
                last_id = (await post(data=form)).get("id", last_id)
    except Exception as exc:
        return send_error(f"Webex standalone send failed: {exc}")
    return {"success": True, "message_id": last_id}


def _env_enablement() -> dict | None:
    """Seed ``PlatformConfig.extra`` from env so an env-only setup shows up in gateway status."""
    if not str(_get_scoped_secret("WEBEX_BOT_TOKEN", "") or "").strip():
        return None
    return _seed_extra_from_env((
        ("WEBEX_BOT_TOKEN", "token", None),
        ("WEBEX_WEBHOOK_URL", "webhook_url", None),
        ("WEBEX_WEBHOOK_SECRET", "webhook_secret", None),
        ("WEBEX_WEBHOOK_HOST", "webhook_host", None),
        ("WEBEX_WEBHOOK_PORT", "webhook_port", int),
        ("WEBEX_POLL_INTERVAL", "poll_interval", float),
        ("WEBEX_REPLY_MODE", "reply_mode", None),
        ("WEBEX_API_URL", "api_url", None),
    ), home_env="WEBEX_HOME_CHANNEL")


_PLATFORM_HINT = (
    "You are chatting with your user through Cisco Webex. Webex renders a Markdown subset: bold, italic, "
    "inline code, fenced code blocks, lists, links and block quotes work; tables and headings render poorly, "
    "so prefer short paragraphs and lists. Messages over ~7000 bytes are split automatically. In group rooms "
    "you only see messages that @mention you. To send a file, include MEDIA:/absolute/path/to/file in your reply."
)


def register(ctx) -> None:
    """Plugin entry point - called by the Hermes plugin system."""
    import dataclasses
    from gateway.platform_registry import PlatformEntry

    kwargs: dict[str, Any] = dict(
        name="webex",
        label="Webex",
        adapter_factory=WebexAdapter,
        dashboard_description="Connect Hermes to Cisco Webex rooms and direct messages as a bot.",
        docs_url="https://developer.webex.com/docs/bots",
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=validate_config,
        required_env=["WEBEX_BOT_TOKEN"],
        install_hint="pip install aiohttp",
        env_enablement_fn=_env_enablement,
        cron_deliver_env_var="WEBEX_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,
        allowed_users_env="WEBEX_ALLOWED_USERS",
        allow_all_env="WEBEX_ALLOW_ALL_USERS",
        max_message_length=MAX_MESSAGE_BYTES,
        emoji="💬",
        pii_safe=False,
        allow_update_command=True,
        platform_hint=_PLATFORM_HINT,
    )
    # Newer PlatformEntry fields: feature-detect so the plugin still loads on older cores.
    known = {f.name for f in dataclasses.fields(PlatformEntry)}
    for key, value in (("allowlist_suppresses_pairing", True), ("display_tier", "medium")):
        if key in known:
            kwargs[key] = value
    ctx.register_platform(**kwargs)
