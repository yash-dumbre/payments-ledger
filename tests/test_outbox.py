import json
from concurrent.futures import ThreadPoolExecutor

import pytest
import redis
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import settings
from app.models import Outbox
from app.worker import publish_batch
from tests.test_transfer import make_account, transfer

STREAM = "test.ledger.events"


@pytest.fixture
def r():
    client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    client.delete(STREAM)
    yield client
    client.delete(STREAM)
    client.close()


class CrashAfterPublish:
    """Wraps a real Redis client: the message is sent, then the worker 'dies'."""

    def __init__(self, real):
        self.real = real

    def xadd(self, *args, **kwargs):
        self.real.xadd(*args, **kwargs)
        raise RuntimeError("simulated crash after publish, before commit")


def add_outbox(engine, n):
    with Session(engine) as s:
        s.add_all(
            [Outbox(event_type="transfer.completed", payload={"n": i}) for i in range(n)]
        )
        s.commit()


def outbox_ids(engine):
    with Session(engine) as s:
        return {row.id for row in s.execute(select(Outbox)).scalars()}


def unpublished(engine):
    with Session(engine) as s:
        return len(
            s.execute(select(Outbox).where(Outbox.published_at.is_(None))).scalars().all()
        )


def stream_ids(r):
    return [int(fields["outbox_id"]) for _id, fields in r.xrange(STREAM)]


def test_publish_marks_rows_and_fills_stream(engine, clean_db, r):
    add_outbox(engine, 5)
    with Session(engine) as s:
        assert publish_batch(s, r, STREAM) == 5
    assert r.xlen(STREAM) == 5
    assert unpublished(engine) == 0
    with Session(engine) as s:
        assert publish_batch(s, r, STREAM) == 0  # nothing left


def test_crash_between_publish_and_commit_loses_nothing(engine, clean_db, r):
    add_outbox(engine, 3)
    with Session(engine) as s:
        with pytest.raises(RuntimeError):
            publish_batch(s, CrashAfterPublish(r), STREAM)
    assert unpublished(engine) == 3  # crash before commit: nothing marked published

    with Session(engine) as s:
        assert publish_batch(s, r, STREAM) == 3  # worker restarts and retries

    ids = stream_ids(r)
    print(f"\nCRASH: stream has {len(ids)} messages for {len(set(ids))} distinct events")
    assert set(ids) == outbox_ids(engine)  # no event lost
    assert len(ids) > len(set(ids))        # at-least-once: a duplicate exists


def test_four_workers_publish_each_event_once(engine, clean_db, r):
    add_outbox(engine, 200)

    def work():
        while True:
            with Session(engine) as s:
                if publish_batch(s, r, STREAM, batch_size=10) == 0:
                    return

    with ThreadPoolExecutor(max_workers=4) as pool:
        for f in [pool.submit(work) for _ in range(4)]:
            f.result()

    ids = stream_ids(r)
    print(f"\nWORKERS: 4 workers, {len(ids)} messages, {len(set(ids))} distinct")
    assert len(ids) == 200
    assert len(set(ids)) == 200
    assert unpublished(engine) == 0


def test_transfer_event_reaches_stream(client, engine, r):
    a = make_account(client, "a", 10000)
    b = make_account(client, "b", 0)
    resp = transfer(client, "k1", a, b, 2500)
    with Session(engine) as s:
        assert publish_batch(s, r, STREAM) == 1
    (_id, fields), = r.xrange(STREAM)
    assert fields["event_type"] == "transfer.completed"
    payload = json.loads(fields["payload"])
    assert payload["transfer_id"] == resp.json()["transfer_id"]
    assert payload["amount_cents"] == 2500