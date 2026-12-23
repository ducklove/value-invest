"""여러 계좌를 합친 최근 매매·계좌별 예수금·최근 배당 조회. 저장된 원장만 읽고 잔고를 바꾸지 않는다."""

import json
from datetime import datetime

from core.errors import AppError
from domain.dividend_verification import NEEDS_REVIEW, pair_receipts
from domain.timeutil import KST, now_kst
from repositories import (
    account_holdings,
    accounts,
    broker_activity,
    broker_trades,
    dividend_receipts,
    portfolio,
    portfolio_trades,
)
from services.portfolio import fx

DEFAULT_LIMIT = 100
# 선물 계좌의 CASH_KRW는 매도 계약 평가액 등을 더한 합산용 환산값이다. 예수금으로는 증권사가 준 예탁금을 쓴다.
_FUTURES_DEPOSITS = ("dsg_csh", "fdv_dsg_amt")
_FUTURES_WITHDRAWABLE = ("drn_pbl_amt", "fdv_wrw_pbl_amt")
_KRW_BALANCES = {"today": "dca", "d1": "nxt_dd_dca", "d2": "nxt2_dd_dca", "withdrawable": "drn_pbl_amt"}


async def _accounts(user: str, account_id: str | None) -> tuple[list[dict], dict[str, str], str | None]:
    await account_holdings.ensure(user)
    if account_id:
        await account_holdings.require_account(user, account_id)
    rows = await accounts.list_accounts(user)
    return [row for row in rows if not account_id or row["account_id"] == account_id], \
        {row["account_id"]: row["name"] for row in rows}, await accounts.get_default_account_id(user)


def _kst_day(text: str) -> str:
    moment = datetime.fromisoformat(text)
    return (moment.astimezone(KST) if moment.tzinfo else moment).date().isoformat()


def _futures_cash(account: dict) -> tuple[float | None, dict] | None:
    """선물 계좌의 (예탁금, 상세). 선물 계좌가 아니면 None. 예탁금을 모르면 환산값으로 대신하지 않는다."""
    snapshot = account["broker_snapshot"]
    if not str(snapshot.get("product") or "").endswith("future"):
        return None
    details = snapshot.get("details") or {}

    def first(keys):
        return next((details[key] for key in keys if details.get(key) is not None), None)

    detail = {"withdrawable": first(_FUTURES_WITHDRAWABLE), "equity": snapshot.get("equity")}
    return first(_FUTURES_DEPOSITS), {key: value for key, value in detail.items() if value is not None}


async def _held_names(user: str) -> dict[str, str]:
    """NH가 해외 종목명을 비워 보내는 행은 보유종목 이름으로 채운다."""
    return {row["stock_code"]: row["stock_name"] for row in await portfolio.get_portfolio(user)}


async def trades(user: str, account_id: str | None = None, limit: int = DEFAULT_LIMIT) -> dict:
    """증권사 체결(일자·종목·매매구분 합계)과 직접 입력한 매매·환전을 최신순으로 합친다."""
    selected, names, default_id = await _accounts(user, account_id)
    held = await _held_names(user)
    items = []
    for row in await broker_trades.recent(user, account_id, limit):
        items.append({
            "date": row["trade_date"], "date_basis": "settlement" if row["market"] == broker_trades.OVERSEAS else "trade",
            "account_id": row["account_id"], "account_name": names.get(row["account_id"], ""), "source": "broker", "side": row["side"],
            "stock_code": row["stock_code"] or row["symbol"], "currency": row["currency"],
            # NH 해외 거래내역은 이름이 비어 오기도 한다.
            "stock_name": row["stock_name"] or held.get(row["stock_code"], ""),
            "quantity": row["quantity"], "price": row["amount"] / row["quantity"] if row["quantity"] else None,
            "amount": row["amount"], "fills": row["fills"]})
    # 계좌로 거르기 전에 자르면 다른 계좌 기록에 밀려 빠진다.
    for row in await portfolio_trades.list_trades(user, -1 if account_id else limit):
        aid = row.get("account_id") or default_id
        if account_id and aid != account_id:
            continue
        item = {"date": _kst_day(row["created_at"]), "date_basis": "recorded", "account_id": aid, "account_name": names.get(aid, ""),
                "source": "manual", "side": row["side"], "stock_code": row["stock_code"], "stock_name": row["stock_name"], "fills": None}
        # 환전 행에는 currency·quantity가 없다.
        if row["side"] == "exchange":
            item.update(currency=row["from_currency"], amount=row["amount"], quantity=None, price=None,
                        to_currency=row["to_currency"], received_amount=row["received_amount"])
        else:
            item.update(currency=row["currency"], amount=row["gross_amount"], quantity=row["quantity"], price=row["price"])
        items.append(item)
    items.sort(key=lambda item: item["date"], reverse=True)
    fetched = await broker_trades.last_fetched(user)
    linked = [row for row in selected if row["broker"]]
    return {"items": items[:limit], "accounts": [
        {"account_id": row["account_id"], "name": row["name"], "last_fetched_at": fetched.get(row["account_id"]),
         # NH 주식 실계좌만 체결을 가져온다. 나머지 연동 계좌는 화면에서 제외 사실을 알린다.
         "supported": row["broker"] == "namuh" and row["connection"]["environment"] == "live" and row["connection"]["product"] == "stocks"}
        for row in linked]}


async def cash(user: str, account_id: str | None = None) -> dict:
    """계좌별 통화 예수금. 선물 계좌를 뺀 나머지는 합계에 쓰는 잔고(account_holdings)와 같고, 증권사 상세는 참고로 붙인다."""
    selected, _, _ = await _accounts(user, account_id)
    by_account: dict[str, list[dict]] = {}
    for row in await account_holdings.list_positions(user, account_id):
        if row["stock_code"].startswith("CASH_"):
            by_account.setdefault(row["account_id"], []).append(row)
    futures = {account["account_id"]: found for account in selected if (found := _futures_cash(account))}
    for aid, (deposit, _) in futures.items():
        by_account[aid] = [{"currency": "KRW", "quantity": deposit}] if deposit else []
    currencies = {row["currency"] for rows in by_account.values() for row in rows if row["quantity"]}
    rates: dict[str, float | None] = {}
    for currency in currencies:
        try:
            rates[currency] = await fx.fx_rate_for_currency(currency)
        except AppError:
            rates[currency] = None  # 환율이 없으면 원통화만 보여 주고 합계에서 빠졌음을 알린다.
    result, totals = [], {}
    for account in selected:
        balances = []
        for row in by_account.get(account["account_id"], []):
            if not row["quantity"]:
                continue
            rate = rates[row["currency"]]
            balances.append({"currency": row["currency"], "amount": row["quantity"], "amount_krw": row["quantity"] * rate if rate else None})
            totals[row["currency"]] = totals.get(row["currency"], 0) + row["quantity"]
        balances.sort(key=lambda item: (item["currency"] != "KRW", -(item["amount_krw"] or 0)))
        link = account["connection"]
        won = json.loads(link["balances_json"]).get("KRW", {}) if link else {}
        detail = {name: won[key] for name, key in _KRW_BALANCES.items() if won.get(key) is not None}
        is_futures = account["account_id"] in futures
        if is_futures:
            detail = futures[account["account_id"]][1]
        result.append({
            "account_id": account["account_id"], "name": account["name"], "broker": account["broker"], "balances": balances, "futures": is_futures,
            "total_krw": sum(item["amount_krw"] or 0 for item in balances),
            "detail": detail or None,
            "last_sync_at": link["last_sync_at"] if link else None, "sync_error": link["sync_error"] if link else None})
    order = sorted(totals, key=lambda currency: (currency != "KRW", -(totals[currency] * (rates[currency] or 0))))
    return {"accounts": result, "total_krw": sum(row["total_krw"] for row in result),
            "totals": [{"currency": currency, "amount": totals[currency], "rate": rates[currency],
                        "amount_krw": totals[currency] * rates[currency] if rates[currency] else None} for currency in order],
            "missing_rates": sorted(currency for currency in currencies if rates[currency] is None)}


async def dividends(user: str, account_id: str | None = None, limit: int = DEFAULT_LIMIT) -> dict:
    """증권사 배당 입금·세금 정산과 직접 입력한 수취 기록. 짝지어진 수취는 증권사 행만 남겨 두 번 세지 않는다."""
    _, names, default_id = await _accounts(user, account_id)
    records = await broker_activity.dividend_records(user)
    receipts = await dividend_receipts.list_receipts(user, -1, verify=False)
    paired = pair_receipts(receipts, records)
    held = await _held_names(user)
    items = []
    for row in [*records, *({**row, "adjustment": True} for row in await broker_activity.dividend_adjustments(user))]:
        code = row["stock_code"] or row["symbol"] or ""
        items.append({
            "date": row["date"], "account_id": row["account_id"], "source": "broker", "adjustment": bool(row.get("adjustment")),
            "stock_code": code, "stock_name": row["stock_name"] or held.get(code, ""), "currency": row["currency"],
            "gross_amount": row["gross_amount"], "tax_amount": row["tax_amount"], "domestic_tax_krw": row["domestic_tax_krw"],
            "net_amount": row["net_amount"], "net_krw": row["income_krw"],
            "verification": NEEDS_REVIEW if row["kind"] == "review" else "nh_confirmed"})
    for index, row in enumerate(receipts):
        if index in paired:
            continue
        items.append({
            "date": row["received_date"], "account_id": row.get("account_id") or default_id, "source": "manual", "adjustment": False,
            "stock_code": row["stock_code"], "stock_name": row["stock_name"], "currency": row["currency"],
            "gross_amount": row["gross_amount"], "tax_amount": row["tax_amount"], "domestic_tax_krw": None,
            "net_amount": row["net_amount"], "net_krw": row["amount_krw"], "verification": None})
    items = [{**item, "account_name": names.get(item["account_id"], "")} for item in items if not account_id or item["account_id"] == account_id]
    items.sort(key=lambda item: item["date"], reverse=True)
    today = now_kst().date().isoformat()

    def total(prefix: str) -> dict:
        rows = [item for item in items if item["date"].startswith(prefix)]
        return {"net_krw": sum(item["net_krw"] or 0 for item in rows), "count": sum(not item["adjustment"] for item in rows),
                "unconverted": sum(item["net_krw"] is None for item in rows)}

    return {"items": items[:limit], "has_more": len(items) > limit, "month": total(today[:7]), "year": total(today[:4]), "as_of": today}
