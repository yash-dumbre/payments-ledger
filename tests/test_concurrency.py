import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models import Account, LedgerEntry, Transfer
from app.service import execute_transfer


# ---------- helpers ----------

def seed(engine, balances):
    with Session(engine) as s:
        accounts = [
            Account(owner=f"u{i}", currency="INR", balance_cents=b)
            for i, b in enumerate(balances)
        ]
        s.add_all(accounts)
        s.commit()
        return [a.id for a in accounts]


def all_balances(engine):
    with Session(engine) as s:
        rows = s.execute(
            select(Account.id, Account.balance_cents).order_by(Account.id)
        ).all()
        return {r[0]: r[1] for r in rows}


def real_transfer(engine, key, src, dst, amount):
    with Session(engine, expire_on_commit=False) as s:
        status, _body, replayed = execute_transfer(s, key, src, dst, amount)
        return status, replayed


def naive_transfer(engine, src_id, dst_id, amount):
    """Deliberately WRONG: no row lock, balance computed in Python, with a
    short sleep between the check and the write to widen the race window."""
    with Session(engine) as s:
        src = s.get(Account, src_id)
        dst = s.get(Account, dst_id)
        if src.balance_cents < amount:
            return 409
        time.sleep(0.2)
        src.balance_cents = src.balance_cents - amount
        dst.balance_cents = dst.balance_cents + amount
        s.commit()
        return 201


def run_together(fns):
    """Run all callables on separate threads, released at the same moment."""
    barrier = threading.Barrier(len(fns))

    def wrap(fn):
        barrier.wait(timeout=10)
        return fn()

    with ThreadPoolExecutor(max_workers=len(fns)) as pool:
        futures = [pool.submit(wrap, fn) for fn in fns]
        return [f.result() for f in futures]


# ---------- tests ----------

def test_unlocked_version_overspends(engine, clean_db):
    src, dst = seed(engine, [1000, 0])
    fns = [partial(naive_transfer, engine, src, dst, 800) for _ in range(10)]
    statuses = run_together(fns)
    successes = statuses.count(201)
    final = all_balances(engine)
    print(
        f"\nUNLOCKED: {successes} of 10 transfers of 800 succeeded from a "
        f"balance of 1000; final balances {final}"
    )
    assert successes > 1  # the bug exists: more than one spend of the same money
    assert final[src] != 1000 - 800 * successes  # balance no longer adds up


def test_concurrent_overspend_exactly_one_wins(engine, clean_db):
    src, dst = seed(engine, [1000, 0])
    fns = [
        partial(real_transfer, engine, f"k{i}", src, dst, 800) for i in range(20)
    ]
    results = run_together(fns)
    statuses = [r[0] for r in results]
    print(
        f"\nLOCKED: {statuses.count(201)} succeeded, "
        f"{statuses.count(409)} rejected, of 20"
    )
    assert statuses.count(201) == 1
    assert statuses.count(409) == 19
    assert all_balances(engine) == {src: 200, dst: 800}


def test_random_concurrent_transfers_keep_invariants(engine, clean_db):
    rng = random.Random(42)
    ids = seed(engine, [10_000] * 10)
    jobs = []
    for i in range(200):
        a, b = rng.sample(ids, 2)  # both directions occur
        jobs.append(partial(real_transfer, engine, f"r{i}", a, b, rng.randint(1, 3000)))

    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(lambda j: j(), jobs))  # a deadlock error would raise here

    statuses = [r[0] for r in results]
    assert set(statuses) <= {201, 409}
    bal = all_balances(engine)
    print(
        f"\nRANDOM: {statuses.count(201)} completed, {statuses.count(409)} "
        f"insufficient funds, total balance {sum(bal.values())}"
    )

    assert sum(bal.values()) == 100_000          # money neither created nor lost
    assert min(bal.values()) >= 0                # no overdraft

    with Session(engine) as s:
        assert s.execute(
            select(func.coalesce(func.sum(LedgerEntry.amount_cents), 0))
        ).scalar_one() == 0                      # debits and credits cancel
        sums = dict(
            s.execute(
                select(LedgerEntry.account_id, func.sum(LedgerEntry.amount_cents))
                .group_by(LedgerEntry.account_id)
            ).all()
        )
    for acc_id, balance in bal.items():
        assert balance == 10_000 + int(sums.get(acc_id, 0))  # balance matches entries


def test_same_key_20_times_concurrently_creates_one_transfer(engine, clean_db):
    a, b = seed(engine, [10_000, 0])
    fns = [partial(real_transfer, engine, "dup-1", a, b, 2500) for _ in range(20)]
    results = run_together(fns)
    statuses = [r[0] for r in results]
    fresh = sum(1 for _status, replayed in results if not replayed)
    print(f"\nSAME KEY x20: statuses {set(statuses)}, fresh executions {fresh}")

    assert all(s == 201 for s in statuses)
    assert fresh == 1
    with Session(engine) as s:
        assert s.execute(select(func.count()).select_from(Transfer)).scalar_one() == 1
    assert all_balances(engine) == {a: 7500, b: 2500}