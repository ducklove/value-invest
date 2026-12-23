"""전체 계좌 합산 화면의 최근 매매·계좌별 예수금·최근 배당 조회 API. account_id를 주면 그 계좌만 본다."""

from typing import Annotated

from fastapi import APIRouter, Query, Request

from core.deps import require_user_id as _user_id
from services.brokers import trade_history
from services.portfolio import account_overview as service

router = APIRouter(prefix="/api/portfolio/overview")
AccountId = Annotated[str | None, Query(min_length=1, max_length=80)]
Limit = Annotated[int, Query(ge=1, le=200)]


@router.get("/trades")
async def trades(request: Request, account_id: AccountId = None, limit: Limit = service.DEFAULT_LIMIT) -> dict:
    return await service.trades(await _user_id(request), account_id, limit)


@router.post("/trades/refresh")
async def refresh_trades(request: Request, account_id: AccountId = None, limit: Limit = service.DEFAULT_LIMIT) -> dict:
    """증권사에서 오늘과 아직 확정하지 않은 최근 거래일을 조회한 뒤 목록을 돌려준다. 주문·잔고는 바꾸지 않는다."""
    user = await _user_id(request)
    errors = await trade_history.refresh(user, account_id)
    return {**await service.trades(user, account_id, limit), "errors": errors}


@router.get("/cash")
async def cash(request: Request, account_id: AccountId = None) -> dict:
    return await service.cash(await _user_id(request), account_id)


@router.get("/dividends")
async def dividends(request: Request, account_id: AccountId = None, limit: Limit = service.DEFAULT_LIMIT) -> dict:
    return await service.dividends(await _user_id(request), account_id, limit)
