# NH 국내주식 주문·체결 알림·주문 API

2026-12-09 구현. NH 나무 OpenAPI의 **국내주식** 연결 계좌(`product = stocks`)에서 보유종목 화면의 호가창으로
주문하고, 다른 프로젝트가 같은 계좌로 주문을 넣을 수 있는 키 기반 API를 제공한다. 체결되면 열린 화면
구석에 잠깐 알림을 띄운다. 다른 증권사·해외주식·선물 단일 주문은 아직 없다(선물은 [롤오버](futures-rollover.md)만).

| 위치 | 역할 |
|---|---|
| `domain/stock_orders.py` | 호가단위·주문 시장(SOR·KRX·NXT)과 시간·가격 검사, REST/WS 호가 정규화, 체결통보 정규화 |
| `services/brokers/namuh_orders.py` | 주문 전송. `ORDER_PATHS`에 `cashBuy`·`cashSell`·`cancel` 추가, 주식은 `Output_0.mkt_orr_no`로 접수 판정 |
| `services/brokers/stock_orders.py` | 계좌 확인, 호가·주문가능수량·당일 주문 조회, 주문·취소, 응답 유실 정산, 체결 알림 생성 |
| `repositories/broker_orders.py` | `broker_orders` 원장(허브·API 주문). 전송 전에 먼저 기록 |
| `repositories/order_api_keys.py` | `order_api_keys`. 원문 키는 저장하지 않고 SHA-256만 보관 |
| `routes/broker_orders.py` | `/api/orders*` — 세션 또는 `Authorization: Bearer vio_…` |
| `services/brokers/realtime.py` | 기존 NH 국내 소켓에 주문 창 호가(`ob` KRX · `nb` NXT · `mb` 통합) 1자리 예약, `d2`/`dv` 체결통보 → 알림 |
| `static/js/portfolio-broker-order.js` | 주문 창과 주문 API 키 창 (`order` 지연 그룹) |
| `static/js/trade-toasts.js` | 체결 알림 팝업(모든 화면, 즉시 로드) |

## 주문 시장 (SOR·KRX·NXT)

2026-12-09 추가. 주문 본문의 `rmt_mkt_cd`로 시장을 고른다. 시장마다 주문을 받는 시간(KST, KRX 거래일)이 다르다.

| 시장 | 접수 시간 | 비고 |
|---|---|---|
| 통합(SOR) | 09:00~15:20 | NH가 KRX·NXT 중 유리한 시장으로 보낸다. 시장 분할 없이(`sor_mkt_sli_yn=N`) 한 곳으로 |
| KRX | 08:30~15:30 | 장전 동시호가·접속매매·장마감 동시호가 |
| NXT | 08:00~08:50 프리마켓 · 09:00:30~15:20 메인마켓 · 15:30~20:00 애프터마켓 | 프리·애프터는 **지정가만**. 애프터마켓 체결은 15:40부터 |

- 시장을 정하지 않으면 기본 시장(`venue_plan`)으로 보낸다: NXT 프리·애프터 시간 → NXT, 09:00~15:20 → SOR,
  그 밖의 KRX 시간(08:50~09:00·15:20~15:30 동시호가) → KRX. NXT에 없는 종목은 KRX만 쓴다.
- NXT 거래 종목 여부는 NH 현재가를 `market_cd=NXT`로 조회해 판단한다(NXT에 없으면 NH가 오류를 돌려준다). 종목별로
  6시간, 오류는 10분 캐시한다. 호가는 SOR이면 통합(`UNT`), 그 밖은 그 시장 호가로 보여 주고 가격을 검사한다.
- SOR 주문 응답의 자주문번호(`anw_cld_mkt_orr_no1` KRX · `…2` NXT)를 원장 `child_order_nos`에 보관한다. 체결 통보와
  주문체결조회가 원주문·자주문 어느 번호로 와도 허브 주문으로 연결한다. 취소는 원주문번호로 보낸다.
- 지원하지 않음: KRX 애프터마켓(2026-09-14 개설, 16:00~20:00)·시간외 종가 — NH 명세에서 주문 코드를 확인하지 못했다.
  신용·공매도도 없다.

## 화면

- 보유종목 행의 **주문** 버튼(국내 6자리 코드, NH 국내주식 계좌가 하나라도 연결돼 있을 때). 합산 화면에서는
  이 종목을 가진 NH 계좌를 먼저 고른다. 계좌를 바꾸면 호가·주문가능수량·오늘 주문을 다시 불러온다.
- **주문 시장** 버튼(통합(SOR)·KRX·NXT): 처음에는 지금의 기본 시장이 선택된다. 접수 시간이 아니거나 NXT에 없는
  종목이면 버튼이 꺼지고 이유를 툴팁으로 보여 준다. 시장을 바꾸면 그 시장의 호가·실시간 구독으로 바꾸고, 고르지 않은
  채 두면 시간대가 바뀔 때 기본 시장을 따라간다(예: 15:20 SOR → KRX). NXT 프리·애프터마켓에서는 시장가를 끈다.
- 10단계 호가: 매도호가가 위, 매수호가가 아래. 가격을 누르면 지정가로 넣는다. 매수는 매도 1호가, 매도는
  매수 1호가로 기본값을 채운다. ± 버튼은 가격대별 호가단위로 움직이고 상·하한가에서 멈춘다.
- **최대**: 매수는 미수 없는 현금 주문가능수량(`buyableQuantity`), 매도는 매도가능수량(`sellableQuantity`).
- **주문 확인 → 전송** 두 단계. 확인 뒤 값을 바꾸면 다시 확인해야 한다. 전송 버튼에 실계좌/모의계좌와
  매수/매도를 적는다. 화면이 보내는 `client_order_id` 덕분에 두 번 눌러도 주문은 한 번이다.
- **오늘 주문**: NH 당일 주문체결조회에 허브 원장의 출처(이 화면·API·외부)를 붙여 보여 준다. MTS·HTS 주문도
  함께 보이며, 미체결 잔량이 있는 원주문만 **잔량 취소**할 수 있다(전량 취소).
- 실시간 호가는 서버의 NH 국내 소켓에 종목·시장 1개만 등록한다(KRX `ob`·NXT `nb`·통합 `mb`, 키당 30등록 중 1자리 예약).
  브라우저는 `{action:"orderbook", account_id, code, venue}`를 보내고, `orderbook`·`orderbook_status` 메시지에 `venue`가 붙는다. 등록이 거절되거나
  4초 안에 승인되지 않으면 3초마다 REST 호가 조회로 대체한다. 실시간 중에도 1분간 변화가 없으면 한 번 조회해
  확인한다. 창을 닫으면 등록을 반납한다.
- 딥링크: `/portfolio?order=005930&side=sell&qty=3&price=70500&account=<account_id>&venue=NXT` (선택 `&mode=algo|switch`로 분할 주문·교체 매매 모드로 바로 열 수 있음) — 창을 채워서 열기만 하고
  **보내지는 않는다**. 브라우저에서 동작하는 형제 프로젝트는 키를 갖지 말고 이 링크를 쓴다.

스팩 헌터는 종목 상세에서 `/spac-order?code=0205H0` 주문 전용 화면을 모달 안에 연다. 호가·계좌 조회와 최종 주문은 허브 세션으로 처리한다. 스팩 헌터에는 주문 API 키나 주문 권한을 전달하지 않는다. 교차 사이트 로그인 쿠키가 차단되면 같은 탭에서 인증한 뒤 스팩 헌터를 배경으로 같은 주문창을 연다.

## 체결 알림

- NH 체결통보(`d2` 국내주식, `dv` 야간선물)는 원래 사용하던 계좌 통보 구독으로 받는다. 이 허브·주문 API로 낸
  주문뿐 아니라 MTS·HTS 등 **외부에서 낸 주문의 체결도 같은 통보로 온다**. 주문번호가 허브 원장(주식 주문·롤오버)에
  있으면 `origin`이 `hub`/`api`/`algo`(분할 주문의 자식 주문), 없으면 `external`이다.
- 서버는 `{type:"fill", id, account_id, account_name, environment, origin, code, name, side, quantity, price, time, order_no, market}`를
  그 사용자의 열린 브라우저에 보낸다. 계좌번호·원문 통보는 보내지 않는다. 같은 체결은 `id`가 같다. `market`은 실제 체결
  시장(KRX·NXT, 통보의 `snd_mkt_cd`)이다. 허브·API 주문의 `side`는 원장 값을 쓴다.
- 팝업은 오른쪽 아래(모바일은 하단 탭바 위)에 5초간 뜨고, 마우스를 올리면 멈춘다. `role=status`·`aria-live=polite`이며
  포커스를 옮기거나 버튼을 두지 않는다. 최대 4개까지 쌓인다. 탭마다 뜨지만 소리는 한 탭만 낸다(localStorage로 조정, 보이는 탭 우선).
- 설정: 포트폴리오 **🔔 알림 → 체결 알림 팝업** — 팝업 표시 / 체결 소리 / 외부 주문 체결 포함. 기본은 모두 켜짐.
  `GET|PUT /api/orders/notify-settings` → `user_settings`의 `order_fill_popup`·`order_fill_sound`·`order_fill_external`("0"이면 끔).
  브라우저는 사용자가 한 번 클릭·키 입력을 하기 전에는 소리를 막는다.
- 메신저(텔레그램·카카오) 알림이 아니라 열린 화면용이다.

## 다른 프로젝트용 주문 API

### 키

계좌 관리 → NH 국내주식 계좌 카드 → **주문 API 키**. 키마다 계좌 1개, 주문당 최대 금액(1,000원~100억 원),
하루 최대 주문 수(1~1,000, 기본 50)를 정한다. 원문 키(`vio_…`)는 만들 때 한 번만 보여 준다. 폐기는 즉시 적용된다.
키는 주문·조회·자기 주문 취소만 할 수 있고 키 관리·설정 API(세션 전용)는 쓸 수 없다.

서버 간 호출만 지원한다. 브라우저에서 다른 origin으로 POST하면 `MutationOriginMiddleware`가 막으므로 키를
브라우저 코드에 넣지 않는다(딥링크를 쓴다).

### 엔드포인트

모두 `Authorization: Bearer <키>`. 키로 호출하면 `account_id`를 생략할 수 있고, 다른 계좌를 지정하면 403이다.

| 메서드·경로 | 설명 |
|---|---|
| `GET /api/orders/accounts` | 키의 계좌 `[{account_id, name, environment, account_mask}]` |
| `GET /api/orders/book?code=005930&venue=` | 10단계 호가 `{price, previous_close, upper, lower, asks:[[가격,잔량]…], bids, total_ask, total_bid, etf, tick, book_time, market_status, venue, venues}` (2초 캐시). `venue`(SOR·KRX·NXT)를 안 주면 지금의 기본 시장. `venues`는 `{default, nxt_listed, trading_day, venues:{SOR:{label, listed, open, session, limit_only, hours}, …}}` |
| `GET /api/orders/capacity?code=&side=buy&price=` | 주문가능수량. 매수 `{quantity, cash}`, 매도 `{quantity, held}` |
| `POST /api/orders` | 주문 |
| `GET /api/orders?code=&refresh=true` | 당일 주문(외부 주문 포함) `{orders:[…], unconfirmed:[…]}` |
| `POST /api/orders/{주문번호}/cancel` | 미체결 잔량 전량 취소. 키는 자기가 낸 주문만 |

주문 본문:

```json
{"code": "005930", "side": "buy", "order_type": "limit", "quantity": 10, "price": 70100, "venue": "SOR", "client_order_id": "bot-20261209-0001"}
```

- `venue`(선택): `SOR`·`KRX`·`NXT`. 생략하면 지금의 기본 시장. 응답의 `venue`로 실제로 보낸 시장을 확인한다.

- `order_type`: `limit`(price 필수) 또는 `market`(price 없음). `quantity`는 정수 1~1,000,000.
- `client_order_id`(선택, `[A-Za-z0-9._:-]{1,64}`): 같은 키로 같은 값을 다시 보내면 **새로 주문하지 않고** 처음 결과를
  `replayed: true`로 돌려준다. 네트워크 재시도에는 반드시 같은 값을 쓴다.
- 응답: `{order_id, state, broker_order_no, message, source:"api:<key_id>", …}`. `state`는 `accepted`(NH 주문번호 있음),
  `unknown`(응답 유실 — NH 주문내역 확인 전 재전송 금지), 오류는 HTTP 상태로 온다.

| 상태 | 원인 |
|---|---|
| 401 | 키 없음·틀림·폐기 |
| 403 | 다른 계좌, 주문당 금액 한도, 하루 주문 수 한도, 다른 출처 주문 취소 |
| 409 | 그 시장의 접수 시간 밖(휴장일 포함), NXT 프리·애프터마켓 시장가, `client_order_id` 동시 중복 |
| 422 | 형식 오류(호가단위·상하한 포함은 400) |
| 429 | 키당 초당 1회 초과 |
| 400 | NH 거절(주문가능금액 부족 등), 호가단위·가격제한폭 위반, NH 주식 계좌 아님, NXT에 없는 종목을 SOR·NXT로 |

```python
import httpx, uuid

HUB = "https://<허브 주소>"
KEY = "vio_..."  # 환경변수·비밀 저장소에서 읽는다

with httpx.Client(base_url=HUB, headers={"Authorization": f"Bearer {KEY}"}, timeout=30) as client:
    book = client.get("/api/orders/book", params={"code": "005930"}).json()
    order = client.post("/api/orders", json={
        "code": "005930", "side": "buy", "order_type": "limit", "quantity": 1,
        "price": book["bids"][0][0], "client_order_id": f"bot-{uuid.uuid4().hex[:12]}",
    })
    order.raise_for_status()
    print(order.json()["state"], order.json()["broker_order_no"])
```

분할 주문(목표 수량을 며칠에 걸쳐 한도 안에서 나눠 사고팔기)은 같은 키로 `/api/orders/algo`를 쓴다.
계약·안전 규칙은 [algo-orders.md](algo-orders.md).

## 안전 규칙

- 전송 직전 서버가 계좌 종류·투자 환경(세션 호출은 화면이 확인한 `environment` 필수)·시장별 접수 시간·호가단위·상하한가를
  그 시장의 REST 호가로 다시 확인한다. 시장가 매수 금액은 상한가로 계산해 키 한도와 비교한다.
- 원장 행을 먼저 쓰고 보낸다. HTTP 200이어도 `Output_0.mkt_orr_no`가 0보다 커야 접수로 본다. 응답 유실·5xx는
  `unknown`이며, 당일 주문체결조회에서 원장에 연결되지 않은 같은 종목·방향·수량·가격·시장의 원주문이 **정확히 하나**일 때만
  연결한다. 자동 재전송은 없다.
- 계좌별 잠금으로 주문을 직렬화한다. NH 호출은 키당 1.1초 간격을 지킨다.
- 증권사 원문 응답·통보·계좌번호·키는 응답·로그에 남기지 않는다(`safe_message`, 키 힌트만 표시).

## 확인이 필요한 NH 필드

공식 예제가 없는 부분은 보수적으로 처리했다. 첫 실거래에서 확인한다.

- 확인됨(2026-12-09 첫 실거래, KRX): 주문 응답 `mkt_orr_no` = 주문체결조회 `itg_orr_no`. 외부(MTS) 주문은 `external`로 나온다.
- `d2`의 `slbygb` 코드: `1`=매도, `2`=매수로 해석하고 그 밖의 값은 방향 없이 "체결"로만 표시한다. 허브·API 주문은 원장의
  방향을 쓰고, 통보 코드와 다르면 `NH 체결통보 매매구분 코드` INFO 로그를 남긴다(외부 체결 해석 확인용).
- `ob`·`nb`·`mb` 호가 필드 접두어(`offer`, `P_offer`, `S_offer`, `S4_`~`S10_`…): 명세상 같은 구성이다. 순서를 믿지 않고 가격으로 정렬한다.
- SOR: 체결 통보 `orderno`와 주문체결조회 행이 원주문번호인지 자주문번호인지. 둘 다 원장에 두어 어느 쪽이어도 연결되지만,
  주문체결조회가 자주문을 따로 나열하면 취소 버튼 위치를 다시 봐야 한다. 첫 SOR 주문 뒤 읽기 전용으로 확인한다.
