import random
import time
import uuid

import requests
from locust import HttpUser, constant, events, task

N_ACCOUNTS = 20
OPENING = 1_000_000_000  # cents per account, so insufficient funds never happens
ACCOUNT_IDS = []


@events.test_start.add_listener
def create_accounts(environment, **kwargs):
    ACCOUNT_IDS.clear()
    for i in range(N_ACCOUNTS):
        r = requests.post(
            f"{environment.host}/accounts",
            json={
                "owner": f"load{i}",
                "currency": "INR",
                "opening_balance_cents": OPENING,
            },
        )
        r.raise_for_status()
        ACCOUNT_IDS.append(r.json()["id"])


@events.test_stop.add_listener
def check_total(environment, **kwargs):
    time.sleep(15)  # let requests already sent to the server finish committing
    total = 0
    for acc_id in ACCOUNT_IDS:
        r = requests.get(f"{environment.host}/accounts/{acc_id}")
        total += r.json()["balance_cents"]
    expected = OPENING * N_ACCOUNTS
    print(f"TOTAL CHECK: total={total} expected={expected} match={total == expected}")


class TransferUser(HttpUser):
    wait_time = constant(0)

    @task
    def transfer(self):
        a, b = random.sample(ACCOUNT_IDS, 2)
        self.client.post(
            "/transfers",
            json={
                "from_account": a,
                "to_account": b,
                "amount_cents": random.randint(1, 1000),
            },
            headers={"Idempotency-Key": str(uuid.uuid4())},
            name="POST /transfers",
        )