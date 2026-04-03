# Exchange Rate Conversion Service

Long-running **WebSocket client** that connects to the upstream `currency-assignment` pipeline, converts stakes to **EUR** using [exchangerate.host](https://exchangerate.host), and returns success or error JSON for each request. Implementation code lives in **`currency_service/`**. All queuing and FX caching are **in-process** (`asyncio`, `cachetools`) — no Redis, database, or message broker.

---

## Prerequisites

| Requirement | Notes |
|-------------|--------|
| **Docker + Docker Compose** | Recommended way to run in production-like environments. |
| **exchangerate.host API key** | Sign up at [exchangerate.host](https://exchangerate.host); `EXCHANGE_API_ACCESS_KEY` is **mandatory** for live FX calls. |
| **Python 3.11+** | Only needed for local development without Docker. |

---

## Quick start (Docker Compose — recommended)

`docker-compose.yml` is in **this directory** (repository root). It builds the image from `currency_service/Dockerfile` and injects secrets from `currency_service/.env`.

1. Copy the template and add your key:

   ```bash
   cp currency_service/.env.example currency_service/.env
   # Edit currency_service/.env — set EXCHANGE_API_ACCESS_KEY=...
   ```

2. From the **repository root**:

   ```bash
   docker compose up --build
   ```

3. Watch logs in the terminal. Stop with **Ctrl+C** (graceful shutdown: WebSocket task cancelled, `request_queue` drained, workers stopped, `aiohttp` session closed).

**Detached mode**

```bash
docker compose up -d --build
docker compose logs -f currency-service
docker compose down
```

---

## Quick start (Docker without Compose)

From the **repository root**:

```bash
docker build -t currency-service ./currency_service
docker run --rm -it --env-file ./currency_service/.env currency-service
```

From `currency_service/`:

```bash
docker build -t currency-service .
docker run --rm -it --env-file .env currency-service
```

Override FX base URL only if required (no trailing slash):

```bash
docker run --rm -it \
  --env-file ./currency_service/.env \
  -e EXCHANGE_API_BASE_URL=https://api.exchangerate.host \
  currency-service
```

The image runs `python -m app.main` with `WORKDIR` `/app` and the package under `./app`. **Do not bake API keys into the image** — pass them via `--env-file` or `-e`.

---

## Quick start (local Python)

For development and debugging only.

```bash
cd currency_service
pip install -r requirements.txt
cp .env.example .env   # add EXCHANGE_API_ACCESS_KEY
python -m app.main
```

`app.main` loads **`currency_service/.env`** (via `python-dotenv`, path resolved from the package) before reading configuration. You can instead export variables in the shell (`EXCHANGE_API_ACCESS_KEY`, etc.).

---

## Configuration

| Variable | Required | Default | Purpose |
|----------|----------|---------|---------|
| `EXCHANGE_API_ACCESS_KEY` | **Yes** (production) | — | exchangerate.host authentication for `GET /convert`. Never logged. |
| `EXCHANGE_API_BASE_URL` | No | `https://api.exchangerate.host` | Override API host (no trailing slash). |
| `CURRENCY_ASSIGNMENT_WS_URI` | No | `wss://currency-assignment.ematiq.com` | Upstream WebSocket URL. |
| `LOG_LEVEL` | No | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`. |

See **`currency_service/.env.example`** for a copy-paste template.

---

## Runtime behaviour (operations)

- **WebSocket:** connect with backoff (1s → … → 30s). **Receiver** parses JSON; valid conversion requests go to an `asyncio.Queue`; **sender** drains a response queue and sends JSON (plus a **1 Hz** outbound heartbeat). **Watchdog** reconnects if no peer heartbeat for **> 2 s** (per assignment).
- **Workers:** multiple async consumers dequeue requests, call the FX provider, compute EUR stake (`Decimal`, 5 dp), enqueue success or error messages.
- **FX:** exchangerate.host historical `/convert` with `date=YYYY-MM-DD` (UTC calendar day of `payload.date`). In-memory **TTL cache** (7200 s, max 1000 entries) and **single-flight locks** keyed by `(currency, UTC instant to the second)` so concurrent identical lookups share one HTTP call.
- **No external state:** safe for a single replica; scaling out would duplicate WS connections unless you redesign routing.

---

## Logs and observability

- Logging goes to **stderr** (structured line: time, level, logger, message).
- **INFO:** startup banner, WebSocket connect / session end, each conversion success or failure, FX HTTP calls on cache miss.
- **DEBUG:** peer heartbeats, cache hits, queued request hints, outbound WS payload metadata.
- In Docker / Compose, use `docker compose logs -f` or your platform’s log aggregation.

---

## Day-to-day operations

| Action | Command / note |
|--------|----------------|
| Deploy new image | `docker compose build --no-cache && docker compose up -d` from repo root |
| Graceful stop | `docker compose down` or SIGTERM / Ctrl+C on foreground process |
| Rotate API key | Update `currency_service/.env`, recreate container (`docker compose up -d --force-recreate`) |

---

## Troubleshooting

| Symptom | Likely cause |
|---------|----------------|
| Process exits immediately with “missing API key” | Empty or unset `EXCHANGE_API_ACCESS_KEY` in environment or `.env`. |
| Frequent WebSocket reconnects | Network issues or upstream not sending heartbeats within 2 s. |
| `Conversion failed` / FX errors | Unsupported currency, invalid historical date, plan limits, or bad key — check exchangerate.host dashboard and response text in logs. |
| High FX API usage | Many distinct `(currency, UTC-second)` keys or TTL expirations — expected under bursty traffic; tune plan or caching policy if needed. |

---

## Testing

```bash
cd currency_service
pytest
```

Unit tests mock the FX provider and queues. `tests/test_ws_integration.py` exercises the path **fake WebSocket → receiver → request queue → worker → response queue → sender** to ensure conversion requests are not dropped without a reply.

---

## Security

- Keep **`currency_service/.env` out of git** (root `.gitignore` ignores `.env` anywhere in the tree).
- **Never** commit API keys or embed them in the Docker image.
- In orchestrators (Kubernetes, etc.), use secrets for `EXCHANGE_API_ACCESS_KEY`.

---

## Assignment reference

The **`TASK.md`** introduction speaks of “real time” exchange conversion; we treat the **normative** requirement as using the rate **valid at** the instant in each request’s `payload.date`. Because exchangerate.host provides **one historical fixing per UTC calendar day**, we implement that as the rate for the **UTC calendar day containing that instant** (see **How `payload.date` maps to the FX API** below).

Behaviour is aligned with **`TASK.md`** in this repository (WebSocket client only, heartbeats, EUR conversion, error replies, 2 h FX caching). Do not publish the solution on public GitHub per assignment instructions.

---

## Architecture summary

| Path | Role |
|------|------|
| `currency_service/app/models.py` | Pydantic v2 messages, discriminator on `type`, `Decimal` stakes (5 dp on output). |
| `currency_service/app/exchange.py` | `ExchangeRateProvider`: exchangerate.host `/convert`, `TTLCache`, per-key `asyncio.Lock`. |
| `currency_service/app/processor.py` | Queue-based workers; `process_conversion_request`. |
| `currency_service/app/ws_client.py` | WS client: backoff, receiver/sender, heartbeat, watchdog. |
| `currency_service/app/main.py` | Wiring, `ClientSession`, graceful shutdown on SIGINT/SIGTERM. |

Transient FX failures (network, timeout, 5xx, 429) are retried with bounded backoff. Non-retryable HTTP 4xx (except 429) fail fast.

**Why in-memory queues?** The assignment forbids extra infrastructure; `asyncio.Queue` gives concurrency without a broker.

**Cache stampede:** after taking the per-key lock, the cache is checked again before HTTP.

---

## How `payload.date` maps to the FX API

1. **`payload.date`** must be **timezone-aware** (naive values rejected).
2. It is normalised to **UTC**.
3. **HTTP `date`** (for exchangerate.host historical `/convert`) is the **UTC calendar day** `YYYY-MM-DD` containing that instant (daily rate contract).
4. **Cache / lock key** is **`(currency uppercase, YYYY-MM-DDTHH:MM:SS)`** in UTC with **microseconds stripped** — same UTC second shares one entry and one in-flight fetch.
5. **TTL** for that key is **7200 s** (per `TASK.md`).

The **response** `payload.date` is **current UTC time** when the conversion finishes (same shape as the task examples).

---

## Stack

`asyncio`, `websockets`, `aiohttp`, `pydantic>=2`, `cachetools`, `python-dotenv`, `decimal.Decimal` for monetary values.

---

## References

- [exchangerate.host](https://exchangerate.host) — API key and documentation  
- Upstream WebSocket (default): `wss://currency-assignment.ematiq.com`
