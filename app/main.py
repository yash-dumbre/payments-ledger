from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session

from app.db import SessionLocal
from app.models import Account
from app.schemas import AccountCreate, TransferRequest
from app.service import execute_transfer

app = FastAPI(title="payments-ledger")


def get_session():
    with SessionLocal() as session:
        yield session


def account_json(acc: Account) -> dict:
    return {
        "id": acc.id,
        "owner": acc.owner,
        "currency": acc.currency,
        "balance_cents": acc.balance_cents,
    }


@app.post("/accounts", status_code=201)
def create_account(body: AccountCreate, session: Session = Depends(get_session)):
    acc = Account(
        owner=body.owner,
        currency=body.currency.upper(),
        balance_cents=body.opening_balance_cents,
    )
    session.add(acc)
    session.commit()
    return account_json(acc)


@app.get("/accounts/{account_id}")
def get_account(account_id: int, session: Session = Depends(get_session)):
    acc = session.get(Account, account_id)
    if acc is None:
        raise HTTPException(status_code=404, detail="account not found")
    return account_json(acc)


@app.post("/transfers")
def create_transfer(
    body: TransferRequest,
    idempotency_key: str = Header(..., min_length=1, max_length=100),
    session: Session = Depends(get_session),
):
    status, payload, replayed = execute_transfer(
        session,
        idempotency_key,
        body.from_account,
        body.to_account,
        body.amount_cents,
    )
    headers = {"Idempotent-Replay": "true"} if replayed else {}
    return JSONResponse(status_code=status, content=payload, headers=headers)