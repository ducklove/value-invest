"""NH 주문·취소 전송: 국내파생 주간(선물 롤오버)과 국내주식 현금 주문. 조회 어댑터(namuh.READ_PATHS)와 분리한다.

- 401(토큰 무효)만 토큰을 새로 받아 한 번 다시 보낸다. 게이트웨이가 처리하지 않은 요청이다.
- 연결 전 실패·429는 전송되지 않은 것으로 보고 오류를 돌려준다.
- 전송 뒤 응답을 받지 못하면 접수 여부를 모르는 것이다. 자동 재전송하지 않고 OrderOutcomeUnknown을 낸다.
- 접수 판정은 공식 안내대로 응답 블록의 주문번호로 한다. HTTP 200·rsp_cd 하나로 판정하지 않는다.
https://www.nhplug.com/openapi-docs/krfuture/llms-full.txt
"""

import asyncio
import logging
import re
import time

import httpx

from core.http import get_http_client
from repositories import brokers
from repositories.broker_secrets import BrokerError
from services.brokers import namuh

logger = logging.getLogger(__name__)
ORDER = "/krfuture/order/v1/day"
CANCEL = "/krfuture/order/v1/dayCancel"
STOCK_BUY = "/krstock/order/v1/cashBuy"
STOCK_SELL = "/krstock/order/v1/cashSell"
STOCK_CANCEL = "/krstock/order/v1/cancel"
ORDER_PATHS = frozenset({ORDER, CANCEL, STOCK_BUY, STOCK_SELL, STOCK_CANCEL})
# 접수 판정에 쓰는 응답 주문번호 필드. 국내주식은 정정·취소에 쓰는 시장주문번호다.
NUMBER_FIELD = {STOCK_BUY: "mkt_orr_no", STOCK_SELL: "mkt_orr_no", STOCK_CANCEL: "mkt_orr_no"}
# SOR 주문이 KRX(1)·NXT(2)로 나간 자주문번호. 체결 통보가 어느 번호로 올지 몰라 함께 보관한다.
CHILD_FIELDS = {STOCK_BUY: ("anw_cld_mkt_orr_no1", "anw_cld_mkt_orr_no2"),
                STOCK_SELL: ("anw_cld_mkt_orr_no1", "anw_cld_mkt_orr_no2"),
                STOCK_CANCEL: ("can_cld_mkt_orr_no1", "can_cld_mkt_orr_no2")}
_NOT_SENT = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout, httpx.UnsupportedProtocol)


class OrderOutcomeUnknown(BrokerError):
    """요청은 보냈으나 접수 여부를 알 수 없다. NH 체결내역으로 확인해야 한다."""

    status_code = 502


def safe_message(raw) -> str:
    """NH 응답 메시지는 사용자에게 보여 준다. 계좌번호처럼 긴 숫자는 가린다."""
    return re.sub(r"\d{8,}", "•••", str(raw or "")).strip()[:200]


def _order_number(data: dict, field: str = "orr_no") -> str | None:
    block = data.get("Output_0")
    if isinstance(block, list) and len(block) == 1:
        block = block[0]
    if not isinstance(block, dict):
        return None
    try:
        number = int(str(block.get(field, "")).strip())
    except ValueError:
        return None
    return str(number) if number > 0 else None


async def submit(user: str, cid: str, environment: str, path: str, body: dict) -> dict:
    """주문 1건을 보낸다. 접수되면 {'order_no', 'children', 'code', 'message'}를 돌려준다(children: SOR 자주문번호)."""
    if path not in ORDER_PATHS or environment not in {"live", "mock"}:
        raise BrokerError("허용되지 않은 NH 주문입니다.")
    secret = await brokers.get_credential(user, cid)
    if secret.get("provider", "namuh") != "namuh":
        raise BrokerError("나무 앱키에 연결된 계좌가 아닙니다.")
    access = await namuh.token(user, cid)
    client = await get_http_client("namuh")
    base = namuh.MOCK if environment == "mock" else namuh.LIVE
    for attempt in range(2):
        headers = {"Authorization": "Bearer " + access, "x-client-id": secret["app_key"],
                   "x-client-secret": secret["app_secret"], "Content-Type": "application/json;charset=utf-8"}
        async with namuh.lock(cid):
            await asyncio.sleep(max(0, namuh.MIN_CALL_INTERVAL - (time.monotonic() - namuh._last_call.get(cid, 0))))
            namuh._last_call[cid] = time.monotonic()
            try:
                response = await client.post(base + path, json={"Input_0": body}, headers=headers)
            except _NOT_SENT:
                raise BrokerError("NH 주문 서버에 연결하지 못했습니다. 주문은 전송되지 않았습니다.") from None
            except httpx.HTTPError:
                logger.warning("NH 주문 응답 유실: path=%s", path)
                raise OrderOutcomeUnknown("NH 주문 응답을 받지 못했습니다. 체결내역을 확인하기 전에는 다시 주문하지 마세요.") from None
        if response.status_code == 401 and attempt == 0:
            access = await namuh.token(user, cid, force=True)
            continue
        if response.status_code == 429:
            raise BrokerError("NH 호출 한도를 초과해 주문이 거절되었습니다. 잠시 후 다시 시도해 주세요.")
        if response.status_code >= 500:
            logger.warning("NH 주문 서버 오류: path=%s status=%s", path, response.status_code)
            raise OrderOutcomeUnknown("NH 주문 서버 오류로 접수 여부를 알 수 없습니다. 체결내역을 확인해 주세요.")
        try:
            data = response.json()
        except ValueError:
            if response.is_success:
                raise OrderOutcomeUnknown("NH 주문 응답을 해석하지 못했습니다. 체결내역을 확인해 주세요.") from None
            data = {}
        if not isinstance(data, dict):
            raise OrderOutcomeUnknown("NH 주문 응답 형식을 확인할 수 없습니다. 체결내역을 확인해 주세요.")
        code, message = str(data.get("rsp_cd", "")).strip(), safe_message(data.get("rsp_msg"))
        detail = (message or "사유 미제공") + (f" ({code})" if code else "")
        if not response.is_success:
            # 게이트웨이(IGW) 단계의 4xx는 주문 처리 전에 거절된 요청이다.
            logger.info("NH 주문 거절: path=%s status=%s rsp_cd=%s", path, response.status_code, code)
            raise BrokerError(f"NH가 주문을 거절했습니다: {detail}")
        number = _order_number(data, NUMBER_FIELD.get(path, "orr_no"))
        if not number:
            # 블록이 빠진 성공 응답과 거절을 메시지로 구분하지 않는다. 호출자가 체결내역으로 확인한다.
            logger.info("NH 주문번호 없음: path=%s rsp_cd=%s", path, code)
            raise OrderOutcomeUnknown(f"NH 응답에 주문번호가 없습니다: {detail}")
        children = [child for field in CHILD_FIELDS.get(path, ()) if (child := _order_number(data, field)) and child != number]
        return {"order_no": number, "children": children, "code": code, "message": message}
    raise BrokerError("NH 인증이 만료되어 주문하지 못했습니다. 다시 시도해 주세요.")
