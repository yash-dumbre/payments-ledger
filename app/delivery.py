import time

import httpx

from app.webhooks import sign


def deliver(
    client: httpx.Client,
    url: str,
    secret: str,
    event_id,
    event_type: str,
    body: bytes,
    max_attempts: int = 5,
    base_delay: float = 1.0,
    sleep=time.sleep,
    clock=time.time,
) -> tuple[bool, int]:
    """POST a signed event. Returns (delivered, attempts_used).

    Every attempt is re-signed with a fresh timestamp. Any non-2xx response
    or network error is retried, with exponential backoff, up to max_attempts.
    """
    for attempt in range(1, max_attempts + 1):
        timestamp = int(clock())
        headers = {
            "Content-Type": "application/json",
            "X-Event-Id": str(event_id),
            "X-Event-Type": event_type,
            "X-Timestamp": str(timestamp),
            "X-Signature": sign(secret, timestamp, body),
        }
        try:
            resp = client.post(url, content=body, headers=headers, timeout=5.0)
            if 200 <= resp.status_code < 300:
                return True, attempt
        except httpx.HTTPError:
            pass
        if attempt < max_attempts:
            sleep(base_delay * 2 ** (attempt - 1))
    return False, max_attempts