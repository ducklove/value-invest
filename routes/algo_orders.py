"""분할 주문 API — 허브 화면(로그인 세션)과 외부 프로젝트(주문 API 키)가 함께 쓴다. 계약: docs/algo-orders.md

API 키로 만든 분할 주문은 그 키로만 조회·제어한다. 키의 주문당 금액 한도는 분할 주문 전체 금액에 적용한다.
"""

from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

from domain import algo_orders as rules
from routes.broker_orders import ClientOrderId, StockCode, _account, _principal, _throttle
from services.brokers import algo_orders, algo_switches

router = APIRouter()
LimitKind = Literal["fixed", "pref_spread", "holding_nav", "spac_liquidation", "etf_nav"]
PairKind = Literal["pref_spread", "holding_nav"]


class AlgoRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: str | None = None
    code: StockCode
    side: Literal["buy", "sell"]
    quantity: Annotated[int, Field(ge=1, le=10_000_000, strict=True)]
    days: Literal[1, 3, 5, 10] = 5
    limit_kind: LimitKind
    limit_param: Annotated[float, Field(allow_inf_nan=False, ge=-100, le=1e9)]
    speed: Literal["patient", "normal"] = "patient"
    max_participation_pct: Annotated[float, Field(ge=0, le=100, allow_inf_nan=False)] = rules.DEFAULT_PARTICIPATION
    vwap_guard: bool = True
    max_amount: Annotated[float, Field(gt=0, le=1e13, allow_inf_nan=False)] | None = None
    dry_run: bool = True
    environment: Literal["live", "mock"] | None = None
    client_order_id: ClientOrderId | None = None


class SwitchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: str | None = None
    environment: Literal["live", "mock"] | None = None
    pair_kind: PairKind
    sell_code: StockCode
    buy_code: StockCode
    quantity: Annotated[int, Field(ge=1, le=10_000_000, strict=True)]
    days: Literal[1, 3, 5, 10] = 5
    param: Annotated[float, Field(allow_inf_nan=False, ge=-1000, le=1000)]
    speed: Literal["patient", "normal"] = "patient"
    dry_run: bool = True
    client_order_id: ClientOrderId | None = None


class AlgoAction(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: str | None = None


@router.get("/api/orders/algo/options")
async def algo_options(request: Request, code: StockCode, side: Literal["buy", "sell"], account_id: str | None = None):
    user, key = await _principal(request)
    return await algo_orders.options(user, _account(account_id, key), code, side)


@router.get("/api/orders/algo/switch/options")
async def switch_options(request: Request, code: StockCode, account_id: str | None = None):
    user, key = await _principal(request)
    return await algo_switches.options(user, _account(account_id, key), code)


@router.get("/api/orders/algo/switch")
async def list_switches(request: Request, account_id: str | None = None, code: StockCode | None = None):
    user, key = await _principal(request)
    return await algo_switches.list_switches(user, _account(account_id, key), code=code, api_key=key)


@router.post("/api/orders/algo/switch")
async def create_switch(payload: SwitchRequest, request: Request):
    user, key = await _principal(request)
    account_id = _account(payload.account_id, key)
    if not key and payload.environment is None:
        raise HTTPException(status_code=422, detail="화면에서 확인한 투자 환경(environment)이 필요합니다.")
    _throttle(key)
    source = f"api:{key['key_id']}" if key else "hub"
    return await algo_switches.create(user, account_id, payload.model_dump(), source=source, api_key=key)


@router.get("/api/orders/algo/switch/{switch_id}")
async def switch_detail(switch_id: int, request: Request):
    user, key = await _principal(request)
    return await algo_switches.detail(user, switch_id, api_key=key)


@router.post("/api/orders/algo/switch/{switch_id}/{action}")
async def switch_action(switch_id: int, action: Literal["pause", "resume", "stop", "go-live"], request: Request,
                        payload: AlgoAction | None = None):
    user, key = await _principal(request)
    _throttle(key)
    handler = {"pause": algo_switches.pause, "resume": algo_switches.resume, "stop": algo_switches.stop,
               "go-live": algo_switches.go_live}[action]
    return await handler(user, switch_id, api_key=key)


@router.get("/api/orders/algo")
async def list_algos(request: Request, account_id: str | None = None, code: StockCode | None = None):
    user, key = await _principal(request)
    return await algo_orders.list_algos(user, _account(account_id, key), code=code, api_key=key)


@router.post("/api/orders/algo")
async def create_algo(payload: AlgoRequest, request: Request):
    user, key = await _principal(request)
    account_id = _account(payload.account_id, key)
    if not key and payload.environment is None:
        raise HTTPException(status_code=422, detail="화면에서 확인한 투자 환경(environment)이 필요합니다.")
    _throttle(key)
    source = f"api:{key['key_id']}" if key else "hub"
    return await algo_orders.create(user, account_id, payload.model_dump(), source=source, api_key=key)


@router.get("/api/orders/algo/{algo_id}")
async def algo_detail(algo_id: int, request: Request):
    user, key = await _principal(request)
    return await algo_orders.detail(user, algo_id, api_key=key)


@router.post("/api/orders/algo/{algo_id}/{action}")
async def algo_action(algo_id: int, action: Literal["pause", "resume", "stop", "go-live"], request: Request,
                      payload: AlgoAction | None = None):
    user, key = await _principal(request)
    _throttle(key)
    handler = {"pause": algo_orders.pause, "resume": algo_orders.resume, "stop": algo_orders.stop,
               "go-live": algo_orders.go_live}[action]
    return await handler(user, algo_id, api_key=key)
