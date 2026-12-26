# payments-ledger
[![CI](https://github.com/yash-dumbre/payments-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/yash-dumbre/payments-ledger/actions/workflows/ci.yml)

A small double-entry payments ledger API that I built to learn how to keep money correct under concurrency. It is a correctness demo, not a real payment system. There is no auth, no bank connection and no fraud checks.

Stack: Python, FastAPI, PostgreSQL, SQLAlchemy 2.0, Alembic, Redis Streams, Locust, pytest.

## What it does

- `POST /accounts` and `GET /accounts/{id}`.
- `POST /transfers` moves money between two accounts. It needs an `Idempotency-Key` header.
- Every transfer writes two ledger entries (a debit and a credit) that sum to zero.
- Each transfer also writes an outbox row in the same database transaction. A worker publishes those rows to a Redis Stream. A second worker sends them as HMAC-signed webhooks.
- Money is stored as integer cents. Floats are rejected.

## How it avoids the usual bugs

| Problem | What I did |
|---|---|
| Two requests spend the same money | `SELECT ... FOR UPDATE` on both accounts, always in id order (so A to B and B to A can't deadlock). The balance is checked while the rows are locked. A `CHECK (balance_cents >= 0)` constraint is the last line of defense. |
| Client retries a request | The idempotency key is claimed with `INSERT ... ON CONFLICT DO NOTHING` inside the same transaction. Same key and same body returns the stored response. Same key with a different body returns 422. |
| Event lost if the app dies after commit | The event is an outbox row written in the same transaction as the transfer. A separate worker publishes it. |
| Two outbox workers publish the same row | Rows are claimed with `FOR UPDATE SKIP LOCKED`. |
| Forged or replayed webhook | HMAC-SHA256 over `timestamp.body`, compared with `hmac.compare_digest`, with a 5-minute timestamp window. |

## Results

All numbers are from my laptop, run on 24 December 2026. Postgres, Redis and the test code all ran on the same machine.

**Concurrency tests** (`tests/test_concurrency.py`, calling the service layer from threads, not over HTTP):

| Test | Result |
|---|---|
| Unlocked version (deliberately wrong), 10 concurrent transfers of 800 from a balance of 1000 | **10 of 10 were accepted**, but the final balances were {200, 800}. This is a lost update: ten transfers were acknowledged and only one deduction landed. |
| Real code, 20 concurrent transfers of 800 from a balance of 1000 | **1 succeeded, 19 rejected**. Final balances {200, 800}. |
| Real code, 200 random transfers on 20 threads, both directions between 10 accounts | 193 completed, 7 insufficient funds. Total balance unchanged (100000), no negative balance, ledger entries sum to 0, and every balance matches its entries. No deadlock. |
| Same idempotency key sent 20 times at once | **1 transfer created**, all 20 responses were 201. |

The concurrency tests passed in 5 consecutive runs. The unlocked demo has a 0.2 s sleep between its balance check and its write, so it shows that the bug exists, not how often it would happen in real traffic.

**Outbox** (`tests/test_outbox.py`):

- A simulated crash after the Redis publish but before the database commit: the restarted worker re-sent the events. The stream had 4 messages for 3 distinct events. Nothing was lost and one was duplicated.
- 4 workers (threads) publishing 200 events: 200 messages, 200 distinct.

**Load test** (Locust, 50 users, 60 s, 20 accounts, one uvicorn process, everything on the same laptop, one run):

- 2752 requests, 0 failures, 45.9 requests/s.
- Median 500 ms, p95 4.8 s, p99 11 s, max 12.8 s.
- Afterwards, the total balance was unchanged (20,000,000,000 cents), every account balance matched its ledger entries, ledger entries summed to 0, and transfers equalled outbox rows.

The latency is not good. I think it is lock contention, because 50 users hit only 20 accounts and each transfer locks two rows, but I haven't diagnosed it.

My first load run reported a total that was 427 cents short. I think my check was reading balances one by one while requests were still committing, not a ledger bug, but I never inspected the database after that run. I changed the check to wait 15 s and re-ran. The re-run matched exactly, and I checked it with SQL as well.

## Delivery guarantees

- **At-least-once, not exactly-once.** If the worker dies after publishing to Redis but before it marks the row published, the event is sent again. Consumers must dedupe on `outbox_id` (for webhooks, `X-Event-Id`).
- Webhook retries use exponential backoff (1, 2, 4, 8 s) and stop after 5 attempts. The event then goes to a dead-letter stream. Every retry is signed again with a fresh timestamp.
- The 5-minute window limits replay but doesn't prevent it. A captured request can be replayed inside the window. My demo receiver doesn't dedupe on event id.
- I also ran the API, both workers and the receiver by hand. A transfer showed up as `ACCEPTED` on the receiver (event 2775). With the receiver stopped, the next transfer (event 2776) landed in the dead-letter stream after 5 attempts. I did this once manually and it is not an automated test.

## Limits

- No authentication, no authorization, one currency per transfer (a mismatch returns 422), no fees or reversals.
- Idempotency keys never expire. Error responses (404, 409) are stored under the key too, so retrying with the same key replays the same error.
- The concurrency tests use threads in one process, and the crash tests simulate a crash with an exception. I didn't kill real processes.
- The webhook worker is sequential, so it blocks while it retries. It retries every non-2xx response, including 4xx. There is one endpoint and one secret, with no rotation.
- The Redis stream is never trimmed.
- The load test is one run on one laptop. Treat the numbers as rough.

## Run it

Needs Docker, Python 3.13 and PowerShell or a shell.

```
git clone https://github.com/yash-dumbre/payments-ledger.git
cd payments-ledger
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Create `.env` from `.env.example`, then:

```
docker compose up -d
alembic upgrade head
python -m pytest -q
```

Run the pieces (one terminal each):

```
uvicorn app.main:app
python -m app.worker
python -m app.webhook_worker
uvicorn app.receiver:app --port 9000
```

Load test: `locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s --host http://127.0.0.1:8000 --csv load`

The test database `ledger_test` is created by `db/init/01_test_db.sql` the first time the Postgres volume is created. If it is missing, run `docker compose down -v` and start again.

## Tests

35 tests: 1 constraint, 10 transfer API, 4 concurrency, 4 outbox, 16 webhook (signature, replay window, retries, retry cap, dead-letter, restart after an unacknowledged read).

I also cloned the repo into a new folder, copied `.env.example` to `.env`, started Docker and ran the tests there: 35 passed. GitHub Actions runs the same tests on every push.