import hashlib
import json

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from app.models import Account, IdempotencyKey, LedgerEntry, Outbox, Transfer


def request_hash(from_account: int, to_account: int, amount_cents: int) -> str:
    body = {
        "from_account": from_account,
        "to_account": to_account,
        "amount_cents": amount_cents,
    }
    raw = json.dumps(body, sort_keys=True).encode()
    return hashlib.sha256(raw).hexdigest()


def execute_transfer(
    session: Session, key: str, from_id: int, to_id: int, amount: int
) -> tuple[int, dict, bool]:
    """Returns (status_code, body, replayed). One transaction per call."""
    try:
        result = _execute(session, key, from_id, to_id, amount)
        session.commit()
        return result
    except Exception:
        session.rollback()
        raise


def _finish(session: Session, key: str, status: int, body: dict):
    session.execute(
        update(IdempotencyKey)
        .where(IdempotencyKey.key == key)
        .values(status_code=status, response_json=body)
    )
    return status, body, False


def _execute(session: Session, key: str, from_id: int, to_id: int, amount: int):
    h = request_hash(from_id, to_id, amount)

    # 1. Claim the idempotency key. If another transaction holds the same key
    #    and has not committed yet, this statement waits for it.
    claimed = session.execute(
        insert(IdempotencyKey)
        .values(key=key, request_hash=h)
        .on_conflict_do_nothing(index_elements=["key"])
        .returning(IdempotencyKey.key)
    ).scalar_one_or_none()

    if claimed is None:
        existing = session.get(IdempotencyKey, key)
        if existing is None:
            raise RuntimeError("idempotency row vanished")
        if existing.request_hash != h:
            return 422, {"error": "idempotency_key_reused_with_different_body"}, False
        return existing.status_code, existing.response_json, True

    # 2. Lock both accounts, always in id order, so two opposite transfers
    #    (A->B and B->A) cannot deadlock.
    accounts = (
        session.execute(
            select(Account)
            .where(Account.id.in_([from_id, to_id]))
            .order_by(Account.id)
            .with_for_update()
        )
        .scalars()
        .all()
    )
    by_id = {a.id: a for a in accounts}

    if from_id not in by_id or to_id not in by_id:
        return _finish(session, key, 404, {"error": "account_not_found"})

    src, dst = by_id[from_id], by_id[to_id]

    if src.currency != dst.currency:
        return _finish(session, key, 422, {"error": "currency_mismatch"})

    # 3. Balance check happens while the row is locked.
    if src.balance_cents < amount:
        return _finish(session, key, 409, {"error": "insufficient_funds"})

    # 4. Double entry: one debit (-) and one credit (+), summing to zero.
    transfer = Transfer(from_account=from_id, to_account=to_id, amount_cents=amount)
    session.add(transfer)
    session.flush()

    session.add_all(
        [
            LedgerEntry(transfer_id=transfer.id, account_id=from_id, amount_cents=-amount),
            LedgerEntry(transfer_id=transfer.id, account_id=to_id, amount_cents=amount),
        ]
    )
    src.balance_cents -= amount
    dst.balance_cents += amount

    body = {
        "transfer_id": transfer.id,
        "status": "completed",
        "from_account": from_id,
        "to_account": to_id,
        "amount_cents": amount,
    }

    # 5. Outbox row in the same transaction as the transfer.
    session.add(Outbox(event_type="transfer.completed", payload=body))

    return _finish(session, key, 201, body)