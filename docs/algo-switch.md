# 교체 매매 (분할 주문 2단계) — 설계·계약

본주↔우선주, 지주사↔자회사 사이에서 **한 종목을 팔고 그 돈으로 짝 종목을 사는** 두 다리 분할 주문.
1단계 분할 주문([algo-orders.md](algo-orders.md))의 실행기·정산·안전 규칙을 그대로 쓰고, 두 다리를 묶는 규칙만 더한다.

핵심 약속:
1. **실현 조건 보장** — 매수 다리의 주문가는 "지금까지 실제로 판 평균가" 기준으로도 조건을 만족해야 한다.
   그래서 실제 체결된 교체의 괴리율(또는 지분가치 대비 가격)은 사용자가 정한 값보다 나빠지지 않는다.
2. **어긋남 한 조각 이내** — 판 돈이 아직 매수로 바뀌지 않은 금액(미매칭 금액)이 매수 종목 1주 값 이상이면 매도 다리는 쉰다.
   한쪽만 체결된 상태의 노출은 매도 한 조각을 넘지 않는다.
3. **매수는 판 돈만큼만** — 매수 다리는 매도 체결 금액(세금·수수료 여유 0.3% 차감)을 넘겨 사지 않는다. 미수 없음.

## 구성과 담당

| 파일 | 역할 | 담당 |
|---|---|---|
| `domain/algo_switch.py` (신규) | 순수 규칙: 다리별 한도, 미매칭·매수 여력, 실현 지표 | core |
| `domain/algo_orders.py` | `decide()`에 `follow_room`·`hold` 키워드 추가(기본값이면 1단계와 동일) | core |
| `repositories/schema.py`, `repositories/algo_switches.py` (신규), `repositories/algo_orders.py` | 표·저장소 | core |
| `services/brokers/algo_switches.py` (신규), `services/brokers/algo_orders.py` | 실행기·옵션 조립·제어 | core |
| `routes/algo_orders.py` | `/api/orders/algo/switch…` (기존 `/{algo_id}` 경로보다 **먼저** 선언) | core |
| `services/brokers/algo_references.py` | 짝 찾기·장중 입력값·과거 분포 | refs |
| `static/js/portfolio-algo-switch.js` (신규), `static/index.html`, `static/css/portfolio.css`, `static/js/portfolio-broker-order.js`(모드 훅만) | 주문 창 "교체 매매" 모드 | ui |

## 짝 종류와 조건

### 본주↔우선주 (`pair_kind = "pref_spread"`)

지표 = 괴리율 `s = (본주가 − 우선주가) ÷ 본주가 × 100`. 파라미터 `param`도 괴리율(%)이다(−50 < param < 100).

| 방향 | 조건 | 매도 다리 한도 (올림) | 매수 다리 한도 (내림) |
|---|---|---|---|
| 본주 팔고 우선주 사기 (`sell_role="common"`) | 괴리율 ≥ param | 우선주 현재가 ÷ (1 − param/100) 이상 | min(본주 현재가, 본주 매도 평균가) × (1 − param/100) 이하 |
| 우선주 팔고 본주 사기 (`sell_role="preferred"`) | 괴리율 ≤ param | 본주 현재가 × (1 − param/100) 이상 | min(우선주 현재가, 우선주 매도 평균가) ÷ (1 − param/100) 이하 |

두 다리 모두 1단계 `limit_price("pref_spread", side, param, {"value": V, "pair_role": 상대역할})`과 같은 식이다.
매수 다리의 V만 `min(상대 현재가, 매도 평균가)`로 바꾼다(아직 체결이 없으면 현재가).

### 지주사↔자회사 (`pair_kind = "holding_nav"`)

지표 = 지주사 가격 ÷ 주당 지분가치 × 100 (`r`, %). 파라미터도 같은 단위다(0 < param ≤ 300).
주당 지분가치 `NAV(x) = (O + x·k) ÷ N` — `x` 교체 대상 자회사 가격, `k` 지주사가 가진 그 자회사 주식 수,
`O` 나머지 상장 자회사 지분 가치 합(장중가), `N` 지주사 유통주식수(발행 − 자사주).

| 방향 | 조건 | 매도 다리 한도 (올림) | 매수 다리 한도 (내림) |
|---|---|---|---|
| 지주사 팔고 자회사 사기 (`sell_role="holding"`) | r ≥ param | NAV(자회사 현재가) × param/100 이상 | ((H × 100/param) × N − O) ÷ k 이하, H = min(지주사 현재가, 지주사 매도 평균가). 0 이하면 한도 없음(None → 쉰다) |
| 자회사 팔고 지주사 사기 (`sell_role="subsidiary"`) | r ≤ param | ((지주사 현재가 × 100/param) × N − O) ÷ k 이상. 0 이하면 1원(짝 조건이 가격과 무관 — VWAP 가드가 보호) | NAV(min(자회사 현재가, 자회사 매도 평균가)) × param/100 이하 |

자회사 비중(`weight_pct = x·k ÷ (O + x·k) × 100`)이 작으면 자회사 가격이 조건에 거의 영향을 주지 않는다. 화면에 비중을 보여 준다.

모든 한도 계산은 `Fraction`으로 하고 호가단위로 매도는 올림(`ceil_tick`), 매수는 내림(`floor_tick`)한다. 입력값 하나라도 없으면 None.

## 두 다리를 묶는 규칙 (domain `algo_switch.rooms`)

- `SELL_COST_RATE = 0.003` (매도 세금·수수료 여유).
- `net = 매도 체결 금액 × (1 − SELL_COST_RATE)`
- `unmatched = net − 매수 체결 금액 − 매수 걸린 주문 금액(가격 × 미체결 수량)`
- 실주문:
  - 매도 다리 `hold`: `unmatched ≥ 매수 종목 가격`(1주 값)이면 `("switch_gap", "매수 쪽이 따라올 때까지 쉽니다.")`.
    매수 가격을 모르면(호가 없음) `unmatched > 0`일 때 쉰다.
  - 매수 다리 `follow_room = max(0, net − 매수 체결 금액)` (매수 다리는 걸린 주문이 없을 때만 새 주문을 내므로 걸린 금액은 빼지 않는다).
  - 매수 완료 `buy_done`: 매도 다리가 끝났고(completed·expired·stopped) 걸린 매수 주문이 없으며 `net − 매수 체결 금액 < 매수 1주 값`.
- 연습 모드: 체결이 없으므로 매도는 쉬지 않고(`hold=None`), 매수 `follow_room` = 이번 회차 매도 결정이 `place`이면
  그 금액 × (1 − SELL_COST_RATE), 아니면 0. `buy_done` = 매도 다리 종료.

## `decide()` 확장 (domain/algo_orders.py)

`decide(now, algo, market, *, limit, working, trading_days_left, jitter=0.5, follow_room=None, hold=None)`

- `hold=(code, reason)`: 걸린 주문 처리(한도 이탈 취소·재호가 판단)는 그대로 하고, **새 주문을 낼 차례가 되면** 대신
  `wait`(code, reason)를 돌려준다.
- `follow_room`(금액, None이 아니면 따라가기 모드): 매수 다리 전용.
  - 목표 수량 완료(`remaining <= 0`) 판단, 하루 몫·일정(`day_done`·`ahead`·`expected`)을 쓰지 않는다. 완료는 실행기가 `buy_done`으로 정한다.
  - 기간 종료·장 시간·시장 경보·호가·기준값·VWAP 가드·VI·참여율·가격 범위 규칙은 그대로.
  - 수량 = `follow_room // 주문가` (참여율 상한 적용). 1주 미만이면 `wait("funding", "매도 체결을 기다립니다.")`.
  - `speed="normal"`이면 늘 뒤처진 것으로 본다(상대 1호가가 한도 안이면 그 잔량까지 바로 낸다). `patient`는 1호가 대기.
  - 최소 간격(`gap`) 규칙은 그대로.
- 기본값(`follow_room=None, hold=None`)에서는 1단계와 결과가 완전히 같아야 한다(기존 테스트 그대로 통과).

## 실행기 (services/brokers/algo_switches.py)

- 다리는 1단계 `algo_orders` 행이다: `switch_id`, `leg`(`sell`/`buy`) 열을 더한다. 자식 주문은 그대로 `broker_orders`(`source='algo:<다리 id>'`).
  다리의 `limit_kind`=pair_kind, `limit_param`=param, `vwap_guard`=1(교체 매매는 항상 켬), `max_participation_pct`=5, `max_amount`=NULL.
  매수 다리 `target_quantity`는 생성 시 추정값(표시용, 최소 1)이다.
- 1단계 `tick()`은 다리를 건너뛰고(`runnable()`이 `switch_id IS NULL`만), 같은 루프에서 교체 매매를 한 건씩 돈다.
- 교체 1건의 한 회차(두 다리의 잠금을 모두 잡고):
  1. 두 다리 모두 1단계 `_settle`로 정산. `_SettleRetry`면 이번 회차를 건너뛴다. 어느 다리든 문제가 있으면 **교체 전체 일시정지**.
  2. 다리별 하루 시작 수량 갱신(1단계와 같음).
  3. 정규장이면 두 종목 호가(force) + `refs.pair_inputs` → domain 다리 한도(매수 다리는 매도 평균가 고정 포함).
  4. `rooms` → 매도 다리 `decide(hold=…)` → 실행 → 매수 다리 `decide(follow_room=…)` → 실행. 매도 정산 직후에 매수를 판단한다.
  5. 매도 다리가 `complete`/`expire`이면 그 다리만 끝낸다. 매수 다리는 `buy_done`이면 `completed`, 기간 종료면 `expired`.
     두 다리가 모두 끝나면 교체도 끝난다(둘 다 completed → completed, 그 밖에 → expired). 남은 미매칭 금액을 알린다.
- 다리의 일시정지 사유(거부·결과 불명·잔고 부족·연속 오류)는 **교체 전체**를 멈춘다. 알림·이벤트는 교체 단위로 낸다(다리별 텔레그램 없음).
- 사용자 제어는 교체 단위만: pause(두 다리 걸린 주문 취소), resume(두 다리 정산 문제 없을 때, 끝난 다리는 그대로), stop(취소), go-live(두 다리 연습 해제).
  1단계 `/api/orders/algo/{algo_id}/{action}`에 다리 id가 오면 409 "교체 매매의 다리는 교체 매매에서 제어합니다."
- 1단계 목록(`GET /api/orders/algo`)에는 다리를 넣지 않는다.
- 텔레그램: 일시정지·완료·만료·중단 + 15:19 뒤 하루 요약 1회.
  제목 `🔁 교체 매매(연습) — 삼성전자 → 삼성전자우`, 본문: 매도 n/목표주·평균가, 매수 m주·평균가, 실현 괴리율, 미매칭 금액.
- 끄기: `NH_ALGO_ORDERS=0`이면 교체 매매도 돌지 않는다(같은 루프).

## 데이터 모델

`algo_orders`에 열 추가(`CORE_COLUMN_MIGRATIONS` — 운영 표가 이미 있다): `switch_id INTEGER`, `leg TEXT`.

`algo_switches`

| 열 | 설명 |
|---|---|
| `switch_id` INTEGER PK AUTOINCREMENT | |
| `google_sub`, `account_id`, `environment`, `source`, `client_order_id` | 1단계와 같음(멱등 키 유니크 인덱스 포함) |
| `pair_kind` | `pref_spread`/`holding_nav` |
| `pair_id` | 형제 도구의 짝 id |
| `sell_role`, `buy_role` | `common`/`preferred`/`holding`/`subsidiary` |
| `sell_code`, `sell_name`, `buy_code`, `buy_name` | |
| `param` REAL | |
| `sell_algo_id`, `buy_algo_id` | 다리 |
| `speed`, `dry_run`, `start_date`, `end_date` | |
| `state` | `active`/`paused`/`completed`/`expired`/`stopped` |
| `pause_reason`, `summary_date`, `last_decision`(JSON), `created_at`, `updated_at` | |

이벤트는 다리의 `algo_order_events`를 쓰고, 교체 단위 이벤트(생성·일시정지·재개·중단·완료)는 매도 다리에 남긴다.

## refs 계약 (services/brokers/algo_references.py)

```python
async def switch_pairs(user: str, account_id: str, code: str) -> list[dict]
```
`code`가 들어간 모든 짝. 본주·우선주 짝은 code가 어느 쪽이든, 지주사 짝은 code가 지주사면 자회사마다 하나,
code가 어떤 지주사의 상장 자회사면 그 지주사마다 하나.
```json
{"pair_kind": "pref_spread", "pair_id": "samsung",
 "common": {"code": "005930", "name": "삼성전자"}, "preferred": {"code": "005935", "name": "삼성전자우"}}
{"pair_kind": "holding_nav", "pair_id": "sk",
 "holding": {"code": "034730", "name": "SK"}, "subsidiary": {"code": "000660", "name": "SK하이닉스", "shares": 146100000.0},
 "meta": {"pair_id": "sk", "total_shares": 0, "treasury_shares": 0, "subsidiaries": [{"code": "", "name": "", "shares": 0}]}}
```

```python
async def pair_inputs(user: str, account_id: str, pair: dict) -> dict
```
NH 장중가만 쓴다(스냅샷 대체 없음). 한 호출 안에서 같은 종목은 한 번만 조회하고, 유효한 결과는 20초 캐시한다(지주사 단위).
```json
{"live": true, "error": null, "common_price": 90000.0, "preferred_price": 70000.0, "metric": 22.22}
{"live": true, "error": null, "holding_price": 80000.0, "sub_price": 200000.0, "sub_shares": 146100000.0,
 "others_value": 1.2e12, "float_shares": 7.0e7, "nav": 140000.0, "weight_pct": 61.3, "metric": 57.1,
 "inputs": [{"code": "000660", "name": "SK하이닉스", "price": 200000.0, "shares": 146100000.0, "value": 2.9e13}]}
```
실패하면 `live: false`, `error`에 한국어 사유, 숫자 칸은 null.

```python
async def pair_band(pair: dict, sell_role: str, current: float | None) -> dict | None
```
1단계 `band()`와 같은 모양·같은 과거 데이터. `default_param`만 방향으로 정한다:
본주 매도 → p80, 우선주 매도 → p20, 지주사 매도 → p80, 자회사 매도 → p20.

## REST 계약

로그인 세션 또는 주문 API 키. 키로 만든 교체 매매는 그 키로만 조회·제어한다. 세션 요청은 `environment` 필수(1단계와 같음).

`GET /api/orders/algo/switch/options?account_id=&code=`
```json
{"code": "005930", "name": "삼성전자",
 "candidates": [
  {"pair_kind": "pref_spread", "pair_id": "samsung", "sell_role": "common", "buy_role": "preferred",
   "sell": {"code": "005930", "name": "삼성전자", "price": 90000},
   "buy": {"code": "005935", "name": "삼성전자우", "price": 70000},
   "label": "삼성전자 팔고 삼성전자우 사기",
   "param_label": "괴리율(%) 이상일 때 교체", "metric_label": "괴리율", "metric": 22.22,
   "band": {"metric": "괴리율", "unit": "%", "low": 17.2, "p20": 19.8, "p50": 21.9, "p80": 24.1, "high": 27.5,
            "current": 22.2, "current_pct": 61, "days": 250, "default_param": 24.1},
   "default_param": 24.1, "limits": {"sell": 92300, "buy": 68300},
   "inputs": {"common_price": 90000.0, "preferred_price": 70000.0},
   "weight_pct": null, "available": true, "error": null}
 ],
 "defaults": {"days": 5, "speed": "patient", "dry_run": true, "sell_cost_rate": 0.003},
 "start_date": "20261209", "day_choices": {"1": "20261209", "3": "20261211", "5": "20261215", "10": "20261222"}}
```
- 후보는 두 방향 모두(이 종목을 파는 쪽, 이 종목을 사는 쪽). `limits`는 `default_param`·현재가 기준(매도 평균가 없음).
- `inputs`는 화면에서 파라미터를 바꿀 때 한도를 다시 계산하는 데 쓴다(본주·우선주: `common_price`, `preferred_price`;
  지주사: `holding_price`, `sub_price`, `sub_shares`, `others_value`, `float_shares`).
- 팔 수 있는 수량은 넣지 않는다. 화면이 고른 후보의 매도 종목으로 `GET /api/orders/capacity?code=&side=sell`을 부른다.
- `available: false`이면 `error`에 사유(장중가 없음 등).

`POST /api/orders/algo/switch`
```json
{"account_id": "...", "environment": "live", "pair_kind": "pref_spread", "sell_code": "005930", "buy_code": "005935",
 "quantity": 100, "days": 5, "param": 24.1, "speed": "patient", "dry_run": true, "client_order_id": null}
```
- 서버가 `switch_pairs`로 짝·방향을 다시 확인한다(목록에 없는 조합은 400). `quantity`는 **매도 수량**, 매도 가능 수량 이하.
- 매수 다리 추정 수량 = `floor(quantity × 매도 현재가 × (1 − 0.003) ÷ 매수 현재가)` (최소 1).
- API 키: `quantity × 매도 현재가`가 키의 주문당 한도를 넘으면 거부.
- 응답: 교체 매매 1건(아래).

`GET /api/orders/algo/switch?account_id=&code=` → `{"switches": [...]}` (진행 중 + 최근 종료 20건, code는 어느 다리든)
`GET /api/orders/algo/switch/{switch_id}` → 교체 매매 + `"events"`(두 다리 합쳐 최신 50건, 각 이벤트에 `"leg": "sell"|"buy"`)
`POST /api/orders/algo/switch/{switch_id}/pause|resume|stop|go-live`

교체 매매 응답 형태
```json
{"switch_id": 3, "account_id": "...", "environment": "live", "source": "hub", "client_order_id": null,
 "pair_kind": "pref_spread", "pair_id": "samsung", "sell_role": "common", "buy_role": "preferred", "param": 24.1,
 "label": "삼성전자 → 삼성전자우", "condition_label": "괴리율 24.1% 이상일 때 교체",
 "state": "active", "pause_reason": null, "dry_run": true, "speed": "patient",
 "start_date": "20261209", "end_date": "20261215",
 "sell": {"...": "1단계 분할 주문 응답 형태(매도 다리)"}, "buy": {"...": "1단계 분할 주문 응답 형태(매수 다리)"},
 "sold_amount": 4500000.0, "bought_amount": 4440000.0, "unmatched_amount": 46500.0,
 "realized_metric": 23.4, "live_metric": 22.2,
 "last_decision": {"sell": {"action": "wait", "code": "switch_gap", "reason": "…", "at": "…"},
                   "buy": {"action": "place", "code": "passive", "reason": "…", "at": "…"}},
 "created_at": "…", "updated_at": "…"}
```
`realized_metric`: 본주·우선주만 — 본주 매도면 `(매도 평균가 − 매수 평균가) ÷ 매도 평균가 × 100`,
우선주 매도면 `(매수 평균가 − 매도 평균가) ÷ 매수 평균가 × 100`. 체결이 한쪽이라도 없거나 지주사 짝이면 null.

## 화면 (주문 창)

- 모드 탭에 **교체 매매**를 더한다(일반 주문·분할 주문 옆). 고르면 옵션을 불러오고, 후보가 없으면 "이 종목은 교체할 짝이 없습니다."
- 후보 고르기(방향 포함 라벨) → 매도 종목 팔 수 있는 수량 조회 → 매도 수량(최대 버튼) → 기간(1단계와 같은 칩) →
  조건 값(밴드: 최근 1년 범위·지금 위치, 1단계 밴드 표시 재사용) → 계산된 두 한도(매도 ○원 이상, 매수 ○원 이하)와
  매수 추정 수량 → 속도 → 확인 블록(연습 모드 기본, 실계좌 배지) → 시작.
- 지주사 짝은 자회사 비중을 보여 주고, 비중 20% 미만이면 "자회사 가격이 조건에 거의 영향을 주지 않습니다" 안내.
- 아래에 교체 매매 현황: 두 다리 진행 막대(매도 n/목표, 매수 m주), 평균가, 실현 괴리율, 미매칭 금액, 다리별 최근 판단,
  일시정지·재개·중단·실주문 전환, 이력 펼치기. 10초 폴링(1단계와 같은 방식).

## 구현 메모

- `GET /api/orders/algo/switch` 응답은 1단계 `GET /api/orders/algo`와 같이 `{"account_id": ..., "switches": [...]}` 형태를 돌려준다.
- `GET /api/orders/algo/switch/options`의 `candidates`는 조회한 `code`를 매도하는 방향을 먼저 배치하고, 각 후보의 `sell.price`/`buy.price`는 `refs.pair_inputs` 장중가(없을 때 조회 종목은 `stock_orders.book` 현재가)를 쓴다.
- `algo_switch.rooms`: `unmatched`는 0 미만으로 내려가지 않게 바닥을 0.0으로 두고, `buy_price`를 알 수 없을 때 `buy_done`은 `sell_final`이고 매수 걸린 주문이 없으며 `buy_room <= 0`일 때만 `True`다(남은 금액이 있으면 다음 정규장까지 유지).
- 실행기(`algo_switches.step`)는 두 다리의 잠금을 `sorted((sell_algo_id, buy_algo_id))` 순으로 잡아 교착을 막고, 매 회차 `refs.switch_pairs`로 최신 짝 메타(`meta.subsidiaries` 등)를 찾아 `refs.pair_inputs`에 넘긴다.
- `algo_orders.tick()`이 1단계 분할 주문 뒤에 `algo_switches.tick(now)`를 함께 호출해 같은 루프·같은 `NH_ALGO_ORDERS=0` 스위치를 공유한다.

