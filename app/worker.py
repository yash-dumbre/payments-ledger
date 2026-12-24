import json
import time

import redis
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.config import settings
from app.db import SessionLocal
from app.models import Outbox

STREAM = "ledger.events"


def publish_batch(session: Session, r, stream: str = STREAM, batch_size: int = 100) -> int:
    """Publish up to batch_size unpublished outbox rows. Returns how many.

    Rows are locked with SKIP LOCKED, so several workers can run at once
    without taking the same row. The Redis send happens BEFORE the commit.
    If the worker dies in between, the rows stay unpublished and are sent
    again later: at-least-once delivery, duplicates possible.
    """
    rows = (
        session.execute(
            select(Outbox)
            .where(Outbox.published_at.is_(None))
            .order_by(Outbox.id)
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        )
        .scalars()
        .all()
    )
    if not rows:
        session.rollback()
        return 0
    try:
        for row in rows:
            r.xadd(
                stream,
                {
                    "outbox_id": row.id,
                    "event_type": row.event_type,
                    "payload": json.dumps(row.payload),
                },
            )
            row.published_at = func.now()
        session.commit()
    except Exception:
        session.rollback()
        raise
    return len(rows)


def main() -> None:
    r = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    print("worker started", flush=True)
    while True:
        with SessionLocal() as session:
            n = publish_batch(session, r)
        if n:
            print(f"published {n}", flush=True)
        else:
            time.sleep(0.5)


if __name__ == "__main__":
    main()