"""국내주식 주문 API — 허브 화면(로그인 세션)과 외부 프로젝트(주문 API 키)가 함께 쓴다.

외부 호출은 `Authorization: Bearer vio_...` 헤더로 인증한다. 키는 한 계좌에 묶이며 주문당 금액·하루
건수 한도와 초당 1건 제한을 받는다. 키 발급·폐기와 체결 알림 설정은 로그인 세션에서만 바꿀 수 있다.
계약: docs/order-api.md
"""

import time
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from core.deps import require_user_id
from core.errors import RateLimitError
from repositories import order_api_keys, user_settings
from repositories.broker_secrets import BrokerError
from services.brokers import stock_orders

router = APIRouter()
StockCode = Annotated[str, StringConstraints(pattern=r"^[0-9][0-9A-Za-z]{5}$")]
ClientOrderId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9._:-]{1,64}$")]
Venue = Literal["SOR", "KRX", "NXT"]
NOTIFY_SETTINGS = {
    "popup": "order_fill_popup",
    "sound": "order_fill_sound",
    "external": "order_fill_external",
    "suggest": "algo_suggest",
}
KEY_MIN_INTERVAL = 1.0
_key_calls: dict[str, float] = {}


async def _principal(request: Request) -> tuple[str, dict | None]:
    header = request.headers.get("authorization", "")
    if header[:7].lower() == "bearer ":
        key = await order_api_keys.authenticate(header[7:].strip())
        if not key:
            raise HTTPException(status_code=401, detail="주문 API 키가 올바르지 않거나 폐기되었습니다.")
        return key["google_sub"], key
    return await require_user_id(request), None


def _account(account_id: str | None, key: dict | None) -> str:
    if key:
        if account_id and account_id != key["account_id"]:
            raise HTTPException(status_code=403, detail="이 API 키에 연결된 계좌가 아닙니다.")
        return key["account_id"]
    if not account_id:
        raise HTTPException(status_code=422, detail="account_id가 필요합니다.")
    return account_id


def _throttle(key: dict | None) -> None:
    if not key:
        return
    now = time.monotonic()
    if now - _key_calls.get(key["key_id"], -KEY_MIN_INTERVAL) < KEY_MIN_INTERVAL:
        raise RateLimitError("주문 API 키는 초당 1건까지 주문·취소할 수 있습니다.")
    _key_calls[key["key_id"]] = now


class OrderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: str | None = None
    code: StockCode
    side: Literal["buy", "sell"]
    order_type: Literal["limit", "market"] = "limit"
    quantity: Annotated[int, Field(ge=1, le=1_000_000, strict=True)]
    price: Annotated[float, Field(gt=0, le=1e9, allow_inf_nan=False)] | None = None
    environment: Literal["live", "mock"] | None = None
    client_order_id: ClientOrderId | None = None
    venue: Venue | None = None  # 없으면 지금 시각·종목의 기본 시장(NXT 프리·애프터 → NXT, 정규장 → SOR, 동시호가 → KRX)

    @model_validator(mode="after")
    def price_matches_type(self):
        if self.order_type == "limit" and self.price is None:
            raise ValueError("지정가 주문에는 price가 필요합니다.")
        if self.order_type == "market" and self.price is not None:
            raise ValueError("시장가 주문에는 price를 보내지 않습니다.")
        return self


class CancelRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: str | None = None


class KeyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: str
    name: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=40)]
    max_order_amount: Annotated[int, Field(ge=1000, le=10_000_000_000, strict=True)]
    daily_order_limit: Annotated[int, Field(ge=1, le=1000, strict=True)] = 50


class NotifySettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    popup: bool | None = None
    sound: bool | None = None
    external: bool | None = None
    suggest: bool | None = None


@router.get("/api/orders/accounts")
async def order_accounts(request: Request):
    user, key = await _principal(request)
    rows = await stock_orders.eligible_accounts(user)
    return [row for row in rows if not key or row["account_id"] == key["account_id"]]


@router.get("/api/orders/book")
async def order_book(request: Request, code: StockCode, account_id: str | None = None, venue: Venue | None = None):
    user, key = await _principal(request)
    return await stock_orders.book(user, _account(account_id, key), code, venue=venue)


@router.get("/api/orders/capacity")
async def order_capacity(request: Request, code: StockCode, side: Literal["buy", "sell"], account_id: str | None = None,
                         price: Annotated[float, Field(gt=0, le=1e9)] | None = None):
    user, key = await _principal(request)
    return await stock_orders.capacity(user, _account(account_id, key), code, side, price)


@router.get("/api/orders")
async def list_orders(request: Request, account_id: str | None = None, code: StockCode | None = None, refresh: bool = False):
    user, key = await _principal(request)
    return await stock_orders.today(user, _account(account_id, key), code=code, force=refresh)


@router.post("/api/orders")
async def place_order(payload: OrderRequest, request: Request):
    user, key = await _principal(request)
    account_id = _account(payload.account_id, key)
    if not key and payload.environment is None:
        raise HTTPException(status_code=422, detail="화면에서 확인한 투자 환경(environment)이 필요합니다.")
    _throttle(key)
    source = f"api:{key['key_id']}" if key else "hub"
    return await stock_orders.place(user, account_id, payload.model_dump(), source=source, api_key=key)


@router.post("/api/orders/{order_no}/cancel")
async def cancel_order(order_no: str, payload: CancelRequest, request: Request):
    user, key = await _principal(request)
    _throttle(key)
    return await stock_orders.cancel(user, _account(payload.account_id, key), order_no, api_key=key)


@router.get("/api/orders/keys")
async def list_keys(request: Request):
    return await order_api_keys.list_for(await require_user_id(request))


@router.post("/api/orders/keys")
async def create_key(payload: KeyRequest, request: Request):
    user = await require_user_id(request)
    await stock_orders.link(user, payload.account_id)
    return await order_api_keys.create(user, payload.account_id, name=payload.name, max_order_amount=payload.max_order_amount,
                                       daily_order_limit=payload.daily_order_limit)


@router.delete("/api/orders/keys/{key_id}")
async def revoke_key(key_id: str, request: Request):
    await order_api_keys.revoke(await require_user_id(request), key_id)
    return {"revoked": key_id}


async def _notify_settings(user: str) -> dict:
    result = {}
    for name, key in NOTIFY_SETTINGS.items():
        value = await user_settings.get_user_setting(user, key)
        result[name] = value != "0"  # 기본값은 모두 켜짐
    return result


@router.get("/api/orders/notify-settings")
async def get_notify_settings(request: Request):
    return await _notify_settings(await require_user_id(request))


@router.put("/api/orders/notify-settings")
async def put_notify_settings(payload: NotifySettings, request: Request):
    user = await require_user_id(request)
    for name, value in payload.model_dump(exclude_none=True).items():
        await user_settings.set_user_setting(user, NOTIFY_SETTINGS[name], "1" if value else "0")
    return await _notify_settings(user)


__all__ = ["router", "BrokerError"]
