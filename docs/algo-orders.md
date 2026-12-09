# 분할 주문 (NH 국내주식) — 설계·계약

목표 수량을 정한 기간 동안 작은 지정가 주문으로 나눠 낸다. 정한 가격 한도 밖에서는 절대 거래하지 않고,
상대 호가를 긁지 않아 체결 비용을 줄인다. 주가 자체의 손실은 막지 못하며, 한도가 빡빡하면 목표를 다 못 채울 수 있다.

1차 범위: 정규장(SOR 기본) 분할 매수·매도, 가격 한도 5종, 쉬는 조건, 연습 모드, 허브 화면, 주문 API.
2차(이번 아님): 교체 매매(본주↔우선주, 지주사↔자회사), NXT 프리/애프터 참여, 조건 충족 시 텔레그램 제안.

## 구성과 담당 파일

| 파일 | 역할 |
|---|---|
| `domain/algo_orders.py` | 순수 규칙: 한도가 계산(`limit_price`), 다음 행동 결정(`decide`), 일정 계산. I/O 없음 |
| `services/brokers/algo_references.py` | 기준값 공급: 우선주 본주가, 지주사 주당 지분가치, 스팩 해산가치, ETF iNAV, 과거 분포(밴드) |
| `repositories/algo_orders.py` + `repositories/schema.py` | `algo_orders`, `algo_order_events` 테이블 |
| `services/brokers/algo_orders.py` | 실행기: 루프·대사(reconcile)·주문/취소 실행·알림 |
| `routes/algo_orders.py` | REST (세션 로그인 + 주문 API 키) |
| `static/js/portfolio-algo-order.js` (+ index.html, portfolio.css) | 주문 창의 "분할" 화면 |

자식 주문은 기존 `services/brokers/stock_orders.place()`를 `source=f"algo:{algo_id}"`로 호출해 낸다.
세션·호가 단위·가격 범위 검증, 원장 선기록, 결과 불명 대사, SOR/KRX/NXT 처리를 그대로 재사용한다.
취소는 `stock_orders.cancel()`.

## 가격 한도 (limit_kind)

모든 종류는 `한도가 = 기준값(V) × 배수`로 계산한다. 매수는 "한도가 이하에서만", 매도는 "한도가 이상에서만" 거래한다.
매수 한도는 호가 단위로 내림, 매도 한도는 올림한다(`domain.stock_orders.tick_size`).

| kind | 기준값 V (장중) | 파라미터 `limit_param` | 한도가 | 적용 종목 |
|---|---|---|---|---|
| `fixed` | — | 가격(원) | param | 전부 |
| `pref_spread` | 짝 종목(본주 또는 우선주) 현재가 | 괴리율 s (%) | 우선주 거래: V×(1−s/100) / 본주 거래: V÷(1−s/100) | common_preferred_spread 쌍 |
| `holding_nav` | 지주사 주당 지분가치 (상장 자회사 시세×보유주식수÷(발행−자사주)) | 지분가치 대비 가격 p (%) | V×p/100 | holding_value 쌍의 지주사 |
| `spac_liquidation` | 스팩 주당 해산가치 (SPAC Hunter `liquidationValuePerShare`) | 해산가치 대비 p (%) | V×p/100 | SPAC Hunter 목록 |
| `etf_nav` | ETF 장중 NAV (NH etfCurrent `itmt_last_nav`) | 괴리율 상한 q (%) | V×(1+q/100) | ETF |

괴리율 정의는 형제 도구와 같다: spread = (본주 − 우선주) ÷ 본주 × 100. 우선주 매수 한도 V×(1−s/100)는
"괴리율이 s% 이상일 때만 산다"와 같고, 우선주 매도는 "괴리율이 s% 이하일 때만 판다"와 같다(같은 식).
본주 거래는 방향이 반대다(괴리율이 좁을 때 본주가 상대적으로 싸다).

지분가치 비율: holding_value의 `ratio` = 지분가치 ÷ 시가총액 × 100. 가격 대비 p = 10000 ÷ ratio.

**기준값 규칙(안전)**: 기준값 계산에 필요한 시세 하나라도 장중 값으로 못 얻으면 V는 None이고, 그 회차는 쉰다.
화면용 계산처럼 스냅샷으로 대신하지 않는다.

### 과거 분포(밴드)

`pref_spread`, `holding_nav`는 형제 도구의 일별 이력에서 최근 250거래일 분포를 만든다.
- 우선주: `{base_url(common_preferred_spread)}/data/history/{pair_id}.json` → `{"dates":[], "common":[], "preferred":[], "spread":[]}`
- 지주사: `{base_url(holding_value)}/data/history/{pair_id}.json` → `{"dates":[], "ratio":[], ...}` (가격 대비 p로 변환해 분포를 만든다)

기본 파라미터: 매수는 "유리한 쪽 20%"(우선주 매수 = spread p80, 본주 매수 = spread p20, 지주사 매수 = p 하위 20%),
매도는 그 반대 20%. 화면에는 "최근 1년 a~b, 지금 c (상위 n%)"로 보여 준다.

## 실행 규칙 (domain `decide`)

- 거래 시간: 정규장 09:10~15:19만 행동한다(장 시작 10분·마감 동시호가 제외). 15:19 이후 걸린 주문은 취소한다.
- 하루 몫: `ceil((목표 − 어제까지 체결) ÷ 남은 거래일(오늘 포함))`. 하루 안에서는 09:10→15:19 선형 일정.
- 조각: 하루 몫 ÷ 12 (최소 1주). 일정보다 한 조각 넘게 앞서 있으면 쉰다.
- 걸린 주문은 항상 1건. 가격은 매수 = min(매수1호가, 한도가), 매도 = max(매도1호가, 한도가).
- 속도 `patient`(느긋): 5분 넘게 안 채워지고 1호가가 우리 가격에서 멀어졌으면 다시 건다(한도 안에서).
  `normal`(보통): 60초 기준으로 다시 걸고, 일정보다 한 조각 넘게 늦으면 상대 1호가에 낸다(한도 안, 1호가 잔량 이하).
- 쉬는 조건: VWAP 가드(매수는 당일 가중평균가 초과 가격 금지, 매도는 미만 금지; 기본 켬), 당일 거래량 참여율 상한(기본 5%),
  VI 발동가 0.5% 이내, 투자경고·위험·단기과열 지정, 정리매매, 장 상태가 정규장이 아님, 호가 없음.
- 기준값 None → 쉰다. 걸린 주문이 새 한도를 벗어나면 취소한다.
- 금액 상한 `max_amount`(선택): 체결 금액 + 걸린 주문 금액 + 새 주문 금액이 넘으면 수량을 줄이거나 쉰다.
- 종료: 남은 수량 0 → `completed`. 마지막 날 15:19 이후 → `expired`. 남은 수량은 쫓지 않는다.

## 안전 규칙 (실행기)

- 자식 주문의 최종 체결 수량을 NH 주문체결조회에서 확정하지 못하면 0으로 가정하지 않고 **일시정지**한다(과매수 방지).
  SOR 부모·자식 번호가 둘 다 보이면 체결 수량은 그중 최댓값을 쓴다.
- 결과 불명·거부·연속 오류 → 일시정지 + 알림. 자동 재전송 없음.
- 매수는 현금 주문가능수량 안에서만(미수 없음), 매도는 매도가능수량 안에서만.
- 재시작 직후에는 걸린 자식 주문부터 대사한 뒤에만 새 주문을 낸다. 파이가 꺼져 있으면 주문이 나가지 않는다.
- 연습 모드(`dry_run`): 같은 결정을 이벤트로만 기록하고 주문은 보내지 않는다. 체결도 가정하지 않는다.
- 중단(`stop`)은 걸린 주문을 즉시 취소한다.
- 자식 주문은 `broker_orders`에 `source='algo:{algo_id}'`로 전송 **전에** 기록된다(재시작 대사의 근거).
  체결은 NH 주문체결조회에서 주문번호가 같은 행의 최댓값으로 정산하고, 정산값은 줄어들지 않는다(`algo_order_fills`).
  접수 직후 90초 동안은 목록에 안 보여도 기다리고, 그 뒤에도 없으면 일시정지한다.
  주문체결조회 자체가 실패하면 그 틱은 아무것도 하지 않는다(걸린 주문이 없다고 가정하지 않음).
- 걸린 주문이 둘 이상 보이면 일시정지. 거부된 자식 주문은 체결 0으로 정산한다.
- 실행 루프는 15초마다(기동 45초 뒤 시작). 주문 시간 밖에는 NH를 부르지 않고, 미정산 자식 주문 확인만 5분에 한 번 한다.
- 알림(텔레그램 등 `channels.dispatch`): 일시정지·완료·만료·중단, 그리고 15:19 뒤 하루 요약 1회.
  체결 토스트의 출처 표시는 `algo`(분할 주문)다.
- 끄기: 환경변수 `NH_ALGO_ORDERS=0`이면 실행 루프(`nh-algo-orders`)를 띄우지 않는다. 기존 분할 주문은 그대로 멈춰 있다.

## 데이터 모델

`algo_orders`

| 컬럼 | 설명 |
|---|---|
| `algo_id` INTEGER PK | |
| `google_sub`, `account_id`, `environment` | |
| `source` | `hub` 또는 `api:{key_id}` |
| `client_order_id` | API 멱등 키(선택) |
| `stock_code`, `stock_name`, `side` | `buy`/`sell` |
| `target_quantity` INTEGER | |
| `start_date`, `end_date` | `YYYYMMDD` 거래일 |
| `limit_kind`, `limit_param` REAL | 위 표 |
| `speed` | `patient`/`normal` |
| `max_participation_pct` REAL | 기본 5 |
| `vwap_guard` INTEGER | 기본 1 |
| `max_amount` REAL NULL | |
| `dry_run` INTEGER | |
| `state` | `active`/`paused`/`completed`/`expired`/`stopped` |
| `pause_reason` TEXT | |
| `filled_quantity` INTEGER, `filled_amount` REAL | 자식 주문 체결 합 |
| `day_date`, `day_start_filled` | 오늘 시작 시점의 체결 수량(하루 몫 계산용) |
| `summary_date` | 하루 요약 알림을 보낸 날 |
| `last_action_at` TEXT, `last_decision` TEXT(JSON) | 마지막 판단 `{action, code, reason, at, limit, reference, vwap, working}` |
| `created_at`, `updated_at` | |

걸린 주문은 컬럼으로 두지 않고 `broker_orders`(`source='algo:{id}'`)와 `algo_order_fills`에서 매번 다시 구한다.

`algo_order_fills`: `order_id`(PK, `broker_orders`), `algo_id`, `filled`, `amount`, `settled`(최종 확정 여부), `updated_at`.
`algo_orders.filled_quantity`·`filled_amount`는 이 표의 합으로 다시 계산한다.

`algo_order_events`: `event_id`, `algo_id`, `at`, `kind`(`placed`/`cancelled`/`filled`/`paused`/`resumed`/`dry_run`/`skip`/`completed`/`expired`/`stopped`/`error`), `message`, `price`, `quantity`.

## REST 계약

로그인 세션 또는 주문 API 키(Bearer `vio_…`). 키로 만든 분할 주문은 그 키로만 조회·제어한다.

`GET /api/orders/algo/options?account_id=&code=&side=buy|sell`
```json
{"code": "005935", "name": "삼성전자우", "side": "buy", "price": 174100,
 "kinds": [
   {"kind": "fixed", "label": "고정 가격", "param_label": "가격(원)", "default_param": 174100,
    "reference": null, "limit_price": 174100, "band": null, "available": true, "error": null},
   {"kind": "pref_spread", "label": "우선주 괴리율", "param_label": "괴리율(%) 이상일 때 매수",
    "default_param": 24.1, "reference": {"value": 225000, "label": "삼성전자 현재가", "live": true, "pair_role": "common"},
    "limit_price": 170700, "band": {"metric": "괴리율", "unit": "%", "low": 17.2, "p20": 19.8, "p50": 21.9,
    "p80": 24.1, "high": 27.5, "current": 22.6, "current_pct": 61, "days": 250},
    "available": true, "error": null}
 ],
 "etf": false,
 "defaults": {"days": 5, "speed": "patient", "max_participation_pct": 5, "vwap_guard": true, "dry_run": true},
 "capacity": {"quantity": 1200}, "start_date": "20261209",
 "trading_days": ["20261209", "20261210", "..."],
 "day_choices": {"1": "20261209", "3": "20261211", "5": "20261215", "10": "20261222"}}
```
`limit_price`는 현재 기준값과 `default_param`으로 계산한 값이다. `reference.pair_role`은 기준 종목의 역할이다(`pref_spread`에서 우선주를 거래하면 `common`). `available: false`이면 `error`에 사유를 담는다.
`trading_days[n-1]`은 `n`거래일 동안 할 때의 종료일, `day_choices`는 고를 수 있는 기간별 종료일이다.
`pref_spread`에서 같은 보통주에 우선주가 여럿이면 `alternatives`에 다른 우선주가 담긴다.

`POST /api/orders/algo` 요청
```json
{"account_id": "...", "code": "005935", "side": "buy", "quantity": 1000, "days": 5,
 "limit_kind": "pref_spread", "limit_param": 24.1, "speed": "patient",
 "max_participation_pct": 5, "vwap_guard": true, "max_amount": null, "dry_run": true,
 "client_order_id": null, "environment": "live"}
```
→ 분할 주문 1건(아래 형태). `days`는 1·3·5·10 중 하나(거래일).
로그인 세션 요청은 화면에서 확인한 `environment`(`live`/`mock`)가 필수이고 계좌의 환경과 달라지면 거부한다.
API 키 요청은 키의 주문당 금액 한도를 분할 주문 전체(목표 수량 × 매수는 한도가, 매도는 현재가)에 적용하고, `max_amount`도 그 한도로 묶는다.
매도는 매도가능수량이 목표 수량 이상이어야 만든다.

`GET /api/orders/algo?account_id=&code=` → `{"algos": [...]}` (진행 중 + 최근 종료 20건)
`GET /api/orders/algo/{algo_id}` → 분할 주문 + `"events": [...]`(최근 50건, 최신 먼저)
`POST /api/orders/algo/{algo_id}/pause` · `/resume` · `/stop` · `/go-live`(연습 → 실주문)

분할 주문 응답 형태
```json
{"algo_id": 7, "account_id": "...", "stock_code": "005935", "stock_name": "삼성전자우", "side": "buy",
 "target_quantity": 1000, "filled_quantity": 240, "avg_fill_price": 170550, "progress_pct": 24.0,
 "start_date": "20261209", "end_date": "20261215", "limit_kind": "pref_spread", "limit_param": 24.1,
 "limit_price": 170700, "reference_value": 225000, "speed": "patient", "max_participation_pct": 5,
 "vwap_guard": true, "max_amount": null, "dry_run": false, "state": "active", "pause_reason": null,
 "working": {"order_no": "12345", "price": 170500, "quantity": 20, "remaining": 20},
 "last_decision": {"action": "wait", "reason": "VWAP보다 비쌉니다", "at": "2026-12-09T10:31:05+09:00"},
 "source": "hub", "created_at": "...", "updated_at": "..."}
```
이벤트: `{"at": "...", "kind": "placed", "message": "170,500원 20주 매수 주문", "price": 170500, "quantity": 20}`
