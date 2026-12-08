"""저장 전에 적용하는 포트폴리오 입력 계약."""

from datetime import date
from typing import Annotated, Literal

from fastapi import HTTPException
from pydantic import BaseModel, Field, StrictBool, ValidationError, field_validator

from services.portfolio.time_windows import today_kst_date

Quantity = Annotated[float, Field(allow_inf_nan=False, ge=-1_000_000_000, le=1_000_000_000)]
Price = Annotated[float, Field(allow_inf_nan=False, ge=0, le=1_000_000_000_000)]


class _HoldingDividendInput(BaseModel):
    dividend_per_share_override: Annotated[Price, Field(strict=True)] | None = None


class HoldingInput(_HoldingDividendInput):
    quantity: Quantity
    avg_price: Price
    target_price: Price | None = None
    target_price_disabled: StrictBool = False
    created_at: date | None = None

    @field_validator("quantity", "avg_price", "target_price", mode="before")
    @classmethod
    def reject_boolean_number(cls, value):
        if isinstance(value, bool):
            raise ValueError("숫자 항목에는 참/거짓을 사용할 수 없습니다.")
        return value

    @field_validator("quantity")
    @classmethod
    def nonzero_quantity(cls, value):
        if value == 0:
            raise ValueError("수량은 0이 아닌 값이어야 합니다.")
        return value

    @field_validator("created_at", mode="before")
    @classmethod
    def calendar_date(cls, value):
        if value in (None, ""):
            return None
        if isinstance(value, date):
            return value
        if not isinstance(value, str) or len(value) != 10:
            raise ValueError("날짜는 YYYY-MM-DD 형식이어야 합니다.")
        return date.fromisoformat(value)

    @field_validator("target_price", mode="before")
    @classmethod
    def empty_target(cls, value):
        return None if isinstance(value, str) and not value.strip() else value


class HoldingMetadataInput(_HoldingDividendInput):
    """연동 여부와 무관하게 편집하는 종목 공통 설정. 잔고 필드는 거절한다."""

    model_config = {"extra": "forbid"}
    stock_name: Annotated[str, Field(min_length=1, max_length=80)] | None = None
    group_name: str | None = None
    target_price: Price | None = None
    target_price_formula: str | None = None
    target_price_disabled: StrictBool = False
    created_at: date | None = None
    memo: Annotated[str, Field(max_length=500)] | None = None

    @field_validator("stock_name", mode="before")
    @classmethod
    def valid_name(cls, value):
        if not isinstance(value, str) or not value.strip():
            raise ValueError("종목명을 입력해 주세요.")
        return value.strip()

    @field_validator("target_price", mode="before")
    @classmethod
    def valid_target(cls, value):
        return HoldingInput.empty_target(HoldingInput.reject_boolean_number(value))

    @field_validator("created_at", mode="before")
    @classmethod
    def valid_date(cls, value):
        return HoldingInput.calendar_date(value)


class CashflowInput(BaseModel):
    type: Literal["deposit", "withdrawal"]
    amount: Annotated[float, Field(allow_inf_nan=False, gt=0, le=1_000_000_000_000)]
    date: str = ""
    memo: Annotated[str, Field(max_length=500)] | None = None

    @field_validator("amount", mode="before")
    @classmethod
    def amount_is_number(cls, value):
        return HoldingInput.reject_boolean_number(value)

    @field_validator("amount")
    @classmethod
    def whole_won(cls, value):
        if not value.is_integer():
            raise ValueError("원화 입출금은 정수 금액으로 입력해 주세요.")
        return value

    @field_validator("date")
    @classmethod
    def valid_date(cls, value):
        parsed = HoldingInput.calendar_date(value)
        if parsed and parsed > today_kst_date():
            raise ValueError("입출금 날짜는 오늘 이후로 지정할 수 없습니다.")
        return value


def validate_input(model: type[BaseModel], payload: dict) -> dict:
    try:
        validated = model.model_validate(payload).model_dump(exclude_unset=True)
    except ValidationError as exc:
        fields = ", ".join(".".join(map(str, error["loc"])) for error in exc.errors())
        raise HTTPException(status_code=400, detail=f"입력값을 확인해 주세요: {fields}") from exc
    return {**payload, **validated}
