import pytest
from sqlalchemy.exc import IntegrityError

from app.models import Account


def test_negative_balance_rejected(session):
    session.add(Account(owner="a", currency="INR", balance_cents=-1))
    with pytest.raises(IntegrityError):
        session.flush()