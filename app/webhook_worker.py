import httpx
import redis

from app.config import settings
from app.delivery import deliver

STREAM = "ledger.events"
DEAD_STREAM = "ledger.events.dead"
GROUP = "webhooks"
CONSUMER = "webhook-1"


def ensure_group(r, stream: str = STREAM) -> None:
    try:
        r.xgroup_create(stream, GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def process_once(
    r,
    client,
    url: str,
    secret: str,
    stream: str = STREAM,
    dead_stream: str = DEAD_STREAM,
    count: int = 10,
    block_ms: int = 1000,
    **deliver_kwargs,
) -> int:
    """Handle up to `count` messages. Returns how many were handled.

    Messages this consumer read but never acknowledged (it crashed) are
    handled first. A message is acknowledged only after delivery succeeded
    or was moved to the dead-letter stream, so a crash can cause a
    duplicate delivery but not a lost one.
    """
    resp = r.xreadgroup(GROUP, CONSUMER, {stream: "0"}, count=count)
    messages = resp[0][1] if resp else []
    if not messages:
        resp = r.xreadgroup(GROUP, CONSUMER, {stream: ">"}, count=count, block=block_ms)
        messages = resp[0][1] if resp else []

    for msg_id, fields in messages:
        body = fields["payload"].encode()
        ok, attempts = deliver(
            client, url, secret, fields["outbox_id"], fields["event_type"], body,
            **deliver_kwargs,
        )
        if not ok:
            r.xadd(dead_stream, {**fields, "attempts": attempts})
        r.xack(stream, GROUP, msg_id)
    return len(messages)


def main() -> None:
    r = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    ensure_group(r)
    print("webhook worker started", flush=True)
    with httpx.Client() as client:
        while True:
            n = process_once(r, client, settings.webhook_url, settings.webhook_secret)
            if n:
                print(f"processed {n}", flush=True)


if __name__ == "__main__":
    main()