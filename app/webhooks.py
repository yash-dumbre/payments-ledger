import hashlib
import hmac
import time

TOLERANCE_SECONDS = 300


class InvalidWebhook(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def sign(secret: str, timestamp: int, body: bytes) -> str:
    message = str(timestamp).encode() + b"." + body
    return hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()


def verify(
    secret: str,
    timestamp_header,
    signature_header,
    body: bytes,
    now=None,
    tolerance: int = TOLERANCE_SECONDS,
) -> None:
    """Raises InvalidWebhook with a reason, or returns None if the request is valid."""
    try:
        timestamp = int(timestamp_header)
    except (TypeError, ValueError):
        raise InvalidWebhook("bad_timestamp")

    current = time.time() if now is None else now
    if abs(current - timestamp) > tolerance:
        raise InvalidWebhook("timestamp_outside_window")

    expected = sign(secret, timestamp, body)
    if not hmac.compare_digest(expected.encode(), (signature_header or "").encode()):
        raise InvalidWebhook("bad_signature")