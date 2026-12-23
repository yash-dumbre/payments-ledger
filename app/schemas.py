from pydantic import BaseModel, Field, model_validator


class AccountCreate(BaseModel):
    owner: str = Field(min_length=1, max_length=100)
    currency: str = Field(min_length=3, max_length=3)
    opening_balance_cents: int = Field(default=0, ge=0, le=10**12, strict=True)


class TransferRequest(BaseModel):
    from_account: int
    to_account: int
    amount_cents: int = Field(gt=0, le=10**12, strict=True)

    @model_validator(mode="after")
    def accounts_differ(self) -> "TransferRequest":
        if self.from_account == self.to_account:
            raise ValueError("from_account and to_account must differ")
        return self