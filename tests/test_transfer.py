from sqlalchemy import func, select

from app.models import LedgerEntry, Outbox, Transfer


def make_account(client, owner, balance, currency="INR"):
    r = client.post(
        "/accounts",
        json={"owner": owner, "currency": currency, "opening_balance_cents": balance},
    )
    assert r.status_code == 201
    return r.json()["id"]


def balance_of(client, account_id):
    return client.get(f"/accounts/{account_id}").json()["balance_cents"]


def transfer(client, key, src, dst, amount):
    return client.post(
        "/transfers",
        json={"from_account": src, "to_account": dst, "amount_cents": amount},
        headers={"Idempotency-Key": key},
    )


def count(session, model):
    return session.execute(select(func.count()).select_from(model)).scalar_one()


def test_transfer_moves_money(client):
    a = make_account(client, "a", 10000)
    b = make_account(client, "b", 0)
    r = transfer(client, "k1", a, b, 2500)
    assert r.status_code == 201
    assert r.json()["status"] == "completed"
    assert balance_of(client, a) == 7500
    assert balance_of(client, b) == 2500


def test_insufficient_funds_rejected(client, session):
    a = make_account(client, "a", 1000)
    b = make_account(client, "b", 0)
    r = transfer(client, "k1", a, b, 2000)
    assert r.status_code == 409
    assert r.json() == {"error": "insufficient_funds"}
    assert balance_of(client, a) == 1000
    assert balance_of(client, b) == 0
    assert count(session, Transfer) == 0


def test_ledger_entries_sum_to_zero(client, session):
    a = make_account(client, "a", 10000)
    b = make_account(client, "b", 0)
    transfer(client, "k1", a, b, 2500)
    assert count(session, LedgerEntry) == 2
    total = session.execute(
        select(func.coalesce(func.sum(LedgerEntry.amount_cents), 0))
    ).scalar_one()
    assert total == 0


def test_same_key_same_body_replays(client, session):
    a = make_account(client, "a", 10000)
    b = make_account(client, "b", 0)
    r1 = transfer(client, "k1", a, b, 2500)
    r2 = transfer(client, "k1", a, b, 2500)
    assert r1.status_code == 201
    assert r2.status_code == 201
    assert r2.headers["idempotent-replay"] == "true"
    assert r2.json()["transfer_id"] == r1.json()["transfer_id"]
    assert count(session, Transfer) == 1
    assert balance_of(client, a) == 7500
    assert balance_of(client, b) == 2500


def test_same_key_different_body_is_422(client, session):
    a = make_account(client, "a", 10000)
    b = make_account(client, "b", 0)
    transfer(client, "k1", a, b, 2500)
    r = transfer(client, "k1", a, b, 3000)
    assert r.status_code == 422
    assert r.json()["error"] == "idempotency_key_reused_with_different_body"
    assert count(session, Transfer) == 1
    assert balance_of(client, a) == 7500


def test_failed_transfer_replays_same_error(client, session):
    a = make_account(client, "a", 1000)
    b = make_account(client, "b", 0)
    r1 = transfer(client, "k1", a, b, 2000)
    r2 = transfer(client, "k1", a, b, 2000)
    assert r1.status_code == 409
    assert r2.status_code == 409
    assert r2.headers["idempotent-replay"] == "true"
    assert count(session, Transfer) == 0


def test_outbox_row_written_with_transfer(client, session):
    a = make_account(client, "a", 10000)
    b = make_account(client, "b", 0)
    transfer(client, "k1", a, b, 2500)
    row = session.execute(select(Outbox)).scalar_one()
    assert row.event_type == "transfer.completed"
    assert row.payload["amount_cents"] == 2500
    assert row.published_at is None


def test_unknown_account_is_404(client):
    a = make_account(client, "a", 1000)
    r = transfer(client, "k1", a, 9999, 100)
    assert r.status_code == 404
    assert r.json() == {"error": "account_not_found"}


def test_float_amount_rejected(client):
    a = make_account(client, "a", 1000)
    b = make_account(client, "b", 0)
    r = client.post(
        "/transfers",
        json={"from_account": a, "to_account": b, "amount_cents": 10.5},
        headers={"Idempotency-Key": "k1"},
    )
    assert r.status_code == 422


def test_self_transfer_rejected(client):
    a = make_account(client, "a", 1000)
    r = transfer(client, "k1", a, a, 100)
    assert r.status_code == 422