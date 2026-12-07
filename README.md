# Webex platform adapter for Hermes

A `kind: platform` plugin that connects the Hermes gateway to Cisco Webex as a **bot**.

## Install

```powershell
pwsh scripts/install.ps1          # syntax-checks, copies webex/ -> $HERMES_HOME/plugins/webex
hermes plugins enable webex
```

`$HERMES_HOME` defaults to `%LOCALAPPDATA%\hermes` on Windows (not `~/.hermes`).

## Configure

1. Create a bot at <https://developer.webex.com/my-apps/new/bot> and copy its access token.
2. Add to Hermes's `.env`:

```
WEBEX_BOT_TOKEN=...
WEBEX_ALLOWED_USERS=alice@example.com,bob@example.com   # sender e-mails
# WEBEX_HOME_CHANNEL=<roomId or e-mail>                  # cron / notification delivery
```

3. `hermes gateway restart`.

### Receiving messages: two modes

| Mode | When | Notes |
|---|---|---|
| **Webhook** | `WEBEX_WEBHOOK_URL` set | Lowest latency. The plugin listens on `WEBEX_WEBHOOK_HOST:PORT` (default `127.0.0.1:8646`), registers the webhook itself, and rejects any delivery without a valid `X-Spark-Signature`. `WEBEX_WEBHOOK_URL` must be the public HTTPS URL that your tunnel or reverse proxy forwards to the listener (its path is the route served). |
| **Polling** | no URL (default) | Works behind a firewall with no inbound access. Polls the 100 most recently active rooms every `WEBEX_POLL_INTERVAL` seconds (default 4). Only messages after startup are processed. |

## Behaviour

- **Group rooms:** Webex only shows bots messages that @mention them; the leading mention is stripped, so `@Hermes /new` works as a command.
- **Direct rooms:** every message is delivered.
- **Users** are identified by e-mail (`WEBEX_ALLOWED_USERS` takes e-mails); the Webex person id is kept as `user_id_alt`.
- **Threads:** replies in a thread stay in it. `WEBEX_REPLY_MODE=thread` starts a thread per top-level group message.
- **Attachments** are downloaded (only from `*.webexapis.com`) for authorized senders; files can be sent back with `MEDIA:/path`.
- **Long replies** are split to stay under Webex's 7439-byte limit (measured in bytes, so non-Latin text is safe).
- **Edits** (`PUT /messages/{id}`) are supported for streaming updates. Webex has no typing-indicator API, so none is sent.

## Test

```powershell
<hermes runtime python> tests/smoke_test.py
```

Runs the adapter against a fake in-process Webex API (polling, signed webhooks, dedup, mention stripping, chunking,
routing, standalone send) in a throwaway `HERMES_HOME`. Also: `hermes plugins validate webex`.

Requires `aiohttp`, which the Hermes runtime already ships.
