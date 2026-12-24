import json

import httpx
import pytest
import redis

from app.config import settings
from app.delivery import deliver
from app.webhook_worker import CONSUMER, GROUP, ensure_group, process_once
from app.webhooks import InvalidWebhook, sign, verify

SECRET = "test-secret"
BODY = b'{"amount_cents": 2500}'
NOW = 1_700_000_000
URL = "http://receiver.test/hook"


def reject_reason(ts_header, sig, body=BODY, now=NOW):
    with pytest.raises(InvalidWebhook) as e:
        verify(SECRET, ts_header, sig, body, now=now)
    return e.value.reason


def make_client(handler):
    return httpx.Client(transport=httpx.MockTransport(handler))


# ---------- signature and replay window ----------

def test_valid_signature_accepted():
    verify(SECRET, str(NOW), sign(SECRET, NOW, BODY), BODY, now=NOW)


def test_tampered_body_rejected():
    sig = sign(SECRET, NOW, BODY)
    assert reject_reason(str(NOW), sig, body=b'{"amount_cents": 9999}') == "bad_signature"


def test_wrong_secret_rejected():
    assert reject_reason(str(NOW), sign("other-secret", NOW, BODY)) == "bad_signature"


def test_missing_signature_rejected():
    assert reject_reason(str(NOW), None) == "bad_signature"


def test_old_timestamp_rejected_even_with_valid_signature():
    ts = NOW - 301
    assert reject_reason(str(ts), sign(SECRET, ts, BODY)) == "timestamp_outside_window"


def test_future_timestamp_rejected():
    ts = NOW + 301
    assert reject_reason(str(ts), sign(SECRET, ts, BODY)) == "timestamp_outside_window"


def test_timestamp_inside_window_accepted():
    ts = NOW - 299
    verify(SECRET, str(ts), sign(SECRET, ts, BODY), BODY, now=NOW)


def test_garbage_timestamp_rejected():
    assert reject_reason("abc", "x") == "bad_timestamp"
    assert reject_reason(None, "x") == "bad_timestamp"


# ---------- delivery and retries ----------

def test_delivery_is_signed_and_verifies():
    seen = []

    def handler(request):
        seen.append(request)
        try:
            verify(
                SECRET,
                request.headers["x-timestamp"],
                request.headers["x-signature"],
                request.content,
            )
        except InvalidWebhook:
            return httpx.Response(401)
        return httpx.Response(200)

    ok, attempts = deliver(
        make_client(handler), URL, SECRET, 7, "transfer.completed", BODY,
        sleep=lambda s: None,
    )
    assert (ok, attempts) == (True, 1)
    assert seen[0].headers["x-event-id"] == "7"


def test_retries_then_succeeds():
    calls, delays = [], []

    def handler(request):
        calls.append(1)
        return httpx.Response(500 if len(calls) < 3 else 200)

    ok, attempts = deliver(
        make_client(handler), URL, SECRET, 1, "transfer.completed", BODY,
        sleep=delays.append,
    )
    assert (ok, attempts) == (True, 3)
    assert delays == [1.0, 2.0]


def test_retry_cap():
    calls, delays = [], []

    def handler(request):
        calls.append(1)
        return httpx.Response(503)

    ok, attempts = deliver(
        make_client(handler), URL, SECRET, 1, "transfer.completed", BODY,
        max_attempts=4, sleep=delays.append,
    )
    assert ok is False
    assert attempts == 4
    assert len(calls) == 4
    assert delays == [1.0, 2.0, 4.0]


def test_network_error_is_retried():
    calls = []

    def handler(request):
        calls.append(1)
        raise httpx.ConnectError("receiver down")

    ok, attempts = deliver(
        make_client(handler), URL, SECRET, 1, "transfer.completed", BODY,
        max_attempts=3, sleep=lambda s: None,
    )
    assert (ok, attempts) == (False, 3)
    assert len(calls) == 3


def test_each_retry_gets_fresh_timestamp_and_signature():
    ticks = iter(range(1000, 10_000, 100))
    seen = []

    def handler(request):
        seen.append((request.headers["x-timestamp"], request.headers["x-signature"]))
        return httpx.Response(500)

    deliver(
        make_client(handler), URL, SECRET, 1, "transfer.completed", BODY,
        max_attempts=3, sleep=lambda s: None, clock=lambda: next(ticks),
    )
    assert [t for t, _ in seen] == ["1000", "1100", "1200"]
    for ts, sig in seen:
        assert sig == sign(SECRET, int(ts), BODY)


# ---------- worker with a real Redis stream ----------

STREAM = "test.webhook.events"
DEAD = "test.webhook.dead"


@pytest.fixture
def r():
    c = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    c.delete(STREAM, DEAD)
    ensure_group(c, STREAM)
    yield c
    c.delete(STREAM, DEAD)
    c.close()


def add_event(r, n):
    r.xadd(
        STREAM,
        {
            "outbox_id": n,
            "event_type": "transfer.completed",
            "payload": json.dumps({"n": n}),
        },
    )


def pending(r):
    return r.xpending(STREAM, GROUP)["pending"]


def test_worker_delivers_and_acks(r):
    add_event(r, 1)
    add_event(r, 2)
    got = []

    def handler(request):
        got.append(request.headers["x-event-id"])
        return httpx.Response(200)

    n = process_once(
        r, make_client(handler), URL, SECRET, STREAM, DEAD,
        block_ms=100, sleep=lambda s: None,
    )
    assert n == 2
    assert got == ["1", "2"]
    assert pending(r) == 0
    assert r.xlen(DEAD) == 0


def test_failed_event_goes_to_dead_stream_after_cap(r):
    add_event(r, 5)
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(500)

    process_once(
        r, make_client(handler), URL, SECRET, STREAM, DEAD,
        block_ms=100, max_attempts=3, sleep=lambda s: None,
    )
    assert len(calls) == 3
    assert r.xlen(DEAD) == 1
    (_id, fields), = r.xrange(DEAD)
    assert fields["outbox_id"] == "5"
    assert fields["attempts"] == "3"
    assert pending(r) == 0


def test_unacked_message_is_delivered_after_worker_restart(r):
    add_event(r, 9)
    r.xreadgroup(GROUP, CONSUMER, {STREAM: ">"}, count=1)  # read, then "crash" before XACK
    assert pending(r) == 1
    got = []

    def handler(request):
        got.append(request.headers["x-event-id"])
        return httpx.Response(200)

    process_once(
        r, make_client(handler), URL, SECRET, STREAM, DEAD,
        block_ms=100, sleep=lambda s: None,
    )
    assert got == ["9"]
    assert pending(r) == 0