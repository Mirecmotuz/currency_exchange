# EXECUTION PLAN: Exchange Rate Conversion Service

## 1. System Context & Core Rules

**Role:** You are an Expert Python Backend Engineer specializing in `asyncio` and robust network programming.

**Task:** Implement an `Exchange Rate Conversion Service` that acts as a WebSocket *client*. The service must connect to an upstream trading pipeline via WebSockets, handle incoming conversion requests concurrently, fetch external exchange rates, recalculate the stakes, and send back success or error responses.

**Strict Constraints & Bans (DO NOT VIOLATE):**
* **Client Only:** You are building a WebSocket CLIENT, not a server. Do NOT create a WebSocket server (e.g., no FastAPI, no Uvicorn, no `websockets.serve()`).
* **No External Infrastructure:** Do NOT use Redis, Memcached, databases, or external message brokers (like Celery, RabbitMQ, or Kafka). All queues and caching MUST be handled in-memory within the Python application.
* **No Unapproved Libraries:** Do NOT install or use any third-party libraries outside of the explicitly approved technology stack that will be provided in the next section.
* **No Blocking I/O:** The main WebSocket receiving loop must never be blocked by network calls (e.g., fetching API rates). You must implement an asynchronous, non-blocking architecture.

### Alignment with `TASK.md` (exchange rate semantics)

These rules track the official assignment text, not an abbreviated “date-only” reading.

* **Rate validity:** Each conversion must use the exchange rate **valid at** the instant in `payload.date` from that request (`TASK.md`, Requirements). Parse `date` as a **timezone-aware** datetime (e.g. suffix `Z` → UTC).
* **Response shape:** Successful replies must carry the updated `stake`, `currency`, and `date` fields as described in `TASK.md` (Message types).
* **Mapping to a free HTTP API:** The provider must derive its HTTP request from that same instant (after normalizing to UTC). Many public APIs expose **only one rate per calendar day**. Where that is true, implement “valid at `date`” as: use the provider’s rate for the **UTC calendar date** that contains the request instant, and **document that interpretation in `README.md`** so reviewers see the deliberate link to `TASK.md`. If you later switch to an API with finer granularity, the HTTP call and cache key must use **matching** granularity so two different instants never incorrectly share one cached rate.

## 2. Technology Stack

You must strictly use the following technologies and libraries. Do not introduce any other heavy frameworks.

* **Python Version:** Python 3.11 or higher. You are expected to use modern `asyncio` features, such as `asyncio.TaskGroup` for managing concurrent background tasks safely.
* **WebSockets (`websockets`):** Use this library for handling the continuous, asynchronous WebSocket client connection to the upstream trading service.
* **HTTP Client (`aiohttp`):** Use this for making asynchronous, non-blocking HTTP GET requests to external exchange rate APIs.
* **Data Validation & Serialization (`pydantic>=2.0`):** Use Pydantic V2 for strictly defining, parsing, and validating incoming and outgoing JSON messages. This ensures malformed payloads fail fast and gracefully.
* **In-Memory Caching (`cachetools`):** Use this library, specifically the `TTLCache` class, to meet the requirement of caching external exchange rates for exactly 2 hours (7200 seconds) to prevent external API rate-limiting.
* **Precise Mathematics:** Use the built-in `decimal` module (`decimal.Decimal`) for all stake calculations to avoid floating-point inaccuracies.

## 3. Project Structure

You must strictly follow the directory structure below. Do not create massive single-file scripts. The architecture relies on clear separation of concerns: separating network I/O from business logic and data validation.

```text
./
├── README.md              # Run instructions, architecture (repository root)
├── docker-compose.yml
└── currency_service/
    ├── app/
    │   ├── __init__.py
    │   ├── models.py       # Pydantic models for data validation
    │   ├── exchange.py     # HTTP client, caching, and concurrency locks
    │   ├── processor.py    # Business logic, Producer/Consumer queues
    │   ├── ws_client.py    # WebSocket connection, retries, and watchdog
    │   └── main.py         # Entrypoint, dependency wiring, graceful shutdown
    ├── tests/
    │   ├── __init__.py
    │   └── test_processor.py
    ├── .env.example
    ├── Dockerfile
    └── requirements.txt

## 4. Implementation Phases (Step-by-Step Instructions)

You must implement the application sequentially following these exact phases. Do not jump ahead.

### Phase 1: Data Models (`app/models.py`)
Start by strictly defining the data boundaries using Pydantic V2.
1. **Define Message Types:** Create Pydantic models for the incoming and outgoing JSON structures described in the requirements (Heartbeat, Conversion Request, Conversion Success, Conversion Error).
2. **Polymorphic Parsing:** Implement a mechanism (e.g., Discriminator on the `type` field) to safely parse incoming raw JSON strings into the correct Pydantic model.
3. **Decimal Precision:** Use `decimal.Decimal` for the `stake` field. Configure the model to automatically round outgoing `stake` values to exactly 5 decimal places.
4. **Validation:** Ensure that if an incoming message is malformed (invalid JSON or missing fields), a proper `ConversionError` model can be easily generated to be sent back.

### Phase 2: Business Logic & Caching (`app/exchange.py`)
Implement the component responsible for fetching rates without blocking the system.
1. **HTTP Client:** Create an `ExchangeRateProvider` class that accepts an `aiohttp.ClientSession`. Expose an async API that takes **`target_currency` and the request’s `date` as a timezone-aware `datetime`** (from validated Pydantic input). From that instant, compute the **provider-specific lookup** (e.g. for a daily historical API, the UTC `YYYY-MM-DD` that contains the instant). Fetch the rate that corresponds to **`TASK.md`’s “valid at `date`” rule** under the documented daily-API mapping above.
2. **TTL Cache:** Implement a `cachetools.TTLCache` (maxsize=1000, ttl=7200) inside this class. The cache key MUST uniquely identify **one provider response** for the lookup you actually perform—e.g. `(target_currency, utc_calendar_date_iso)` when the upstream API is daily; if granularity ever increases, extend the key (hour, full truncated timestamp, etc.) so distinct request instants that map to distinct provider rows do not collide in the cache.
3. **Cache Stampede Prevention (Single-Flight Pattern):** This is highly critical. Since multiple requests for the same lookup key might arrive simultaneously, you must implement an `asyncio.Lock` mapped by **that same cache key**.
   - *Logic:* Before fetching from the external API, check the cache. If missing, acquire the lock for that key. Check the cache AGAIN after acquiring the lock. If still missing, make the `aiohttp` call, update the cache, and release the lock.

### Phase 3: Concurrent Processing Engine (`app/processor.py`)
Implement the Producer-Consumer logic to handle bursts of requests.
1. **Queues:** Create two `asyncio.Queue` instances: `request_queue` (for incoming messages) and `response_queue` (for outgoing messages).
2. **Worker Tasks (Consumers):** Create a background async worker function. The application should spawn multiple instances of this worker (e.g., 10 workers).
3. **Worker Logic:** - `await` an item from the `request_queue`.
   - Call the `ExchangeRateProvider` to get the rate.
   - Calculate the new stake: `stake * rate`.
   - Create a `ConversionSuccess` model (or `ConversionError` if the provider fails/unsupported currency).
   - Put the result into the `response_queue`.
   - Call `request_queue.task_done()`.

### Phase 4: Network Layer & Resiliency (`app/ws_client.py`)
Implement the WebSocket lifecycle management (The Producer).
1. **Connection & Backoff:** Write an infinite loop that connects to `wss://currency-assignment.ematiq.com`. Wrap the connection attempt in a `try/except` block. If connection fails or drops, implement an **Exponential Backoff** mechanism (1s, 2s, 4s... up to a max of 30s) before retrying. Reset the backoff delay upon a successful connection.
2. **Task Execution:** Once connected, use `asyncio.TaskGroup` (or `asyncio.gather`) to run three concurrent sub-tasks:
   - **Receiver Task:** `async for msg in websocket:` Parse the message. If it's a heartbeat, update a shared `last_heartbeat` timestamp variable. If it's a conversion request, put it in the `request_queue`.
   - **Sender Task:** Continuously `await` the `response_queue` and send the serialized JSON back through the WebSocket. Also, implement logic to send the outgoing `"type": "heartbeat"` message exactly every 1 second.
   - **Watchdog Task:** An infinite loop that wakes up every 0.5s. It checks `time.time() - last_heartbeat`. If the difference is strictly `> 2.0` seconds, it must force a reconnection by breaking the loop or raising a custom connection exception.

### Phase 5: Assembly, Shutdown & Polish (`app/main.py` & others)
Wire the components together into a production-ready application.
1. **Entrypoint (`main.py`):** Initialize `aiohttp.ClientSession`, the queues, the `ExchangeRateProvider`, and spawn the worker tasks. Then start the WebSocket client.
2. **Graceful Shutdown:** Implement signal handlers for `SIGINT` and `SIGTERM`. When a termination signal is received:
   - Stop accepting new WebSocket connections.
   - Allow the `request_queue` to drain (using `await request_queue.join()`).
   - Close the `aiohttp.ClientSession` cleanly.
   - Exit the process smoothly without massive traceback spam.
3. **Tests (`tests/test_processor.py`):** Write robust `pytest` unit tests using `unittest.mock.AsyncMock`. Explicitly mock the `ExchangeRateProvider` and the Queues to test the worker logic without making actual network calls.
4. **Documentation:** Write a `README.md` at the **repository root** containing local setup instructions (via Docker and directly via Python) and a brief summary of the architectural decisions (e.g., why `asyncio.Queue` was chosen over RabbitMQ, how the Cache Stampede is prevented, and **how `payload.date` maps to the external API** per `TASK.md`). Add a `Dockerfile` under `currency_service/`.