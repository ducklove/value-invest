# 분할 주문 제안 (3단계, 텔레그램) — 설계·계약

보유 종목이 과거 분포의 유리한 끝에 들어오면 허브가 먼저 텔레그램으로 제안한다. 사용자는 버튼 한 번으로
**연습 모드** 분할 매수 또는 교체 매매를 시작한다. 입력 없이 쓰는 기능이다. 1단계 [algo-orders.md](algo-orders.md),
2단계 [algo-switch.md](algo-switch.md)의 생성 함수를 그대로 부른다.

## 원칙

- 텔레그램 버튼은 **연습 모드만** 시작한다. 실주문 전환은 허브 주문 창에서만 한다(텔레그램으로 실주문 없음).
- 제안 판단은 NH 장중가로만 한다(스냅샷 대체 없음). 장중가가 없으면 그 회차는 제안하지 않는다.
- 같은 제안을 반복하지 않는다. 하루 최대 3건, 같은 대상은 5일에 한 번.
- 버튼을 눌렀을 때 서버가 소유자·기한·중복을 다시 확인한다.

## 대상

- 사용자: NH 주식 주문 계좌가 연결돼 있고(`stock_orders.eligible_accounts`), 인증된 텔레그램 채널이 켜져 있으며,
  설정 `algo_suggest`가 "0"이 아닌 사용자.
- 종목: 그 NH 계좌들의 보유 종목(수량 > 0, 국내 상장 6자리).
- 시각: 거래일 09:30~14:50, 30분마다 한 번 검사. 한 번 검사에서 사용자당 짝 20개까지만 본다(NH 호출 예산).

## 제안 종류와 조건

밴드는 2단계 refs(`refs.pair_band`) 또는 1단계 refs(`refs.band`)의 최근 250거래일 분포다. 조건은 "지금 지표가
기본 파라미터(p80/p20)보다 유리한 쪽"이다. 기본 파라미터가 곧 생성할 주문의 `param`이 된다.

| 종류 | 보유 종목 | 조건 | 만들 주문 |
|---|---|---|---|
| `switch` | 짝이 있는 종목 X (짝 Y) | X를 팔고 Y를 사는 방향 밴드에서 지금 지표가 `default_param`을 넘어섬 (본주 매도: 괴리율 ≥ p80, 우선주 매도: ≤ p20, 지주사 매도: r ≥ p80, 자회사 매도: r ≤ p20) | 교체 매매 (X 매도 → Y 매수), param = default_param |
| `buy` | 우선주(본주와 짝) 또는 지주사 | 우선주: 괴리율 ≥ p80. 지주사: r ≤ p20 (1단계 밴드의 매수 기본값) | 분할 매수, limit_kind = pref_spread/holding_nav, limit_param = default_param |

- 한 종목에 여러 제안이 해당되면 `switch`를 먼저, 그 안에서는 밴드 위치가 더 극단인 것 하나만 보낸다.
- `buy`는 보유 수량 기준으로 수량을 고른다(10%, 25%, 최소 1주). `switch`는 매도 가능 수량의 전량·절반(최소 1주).
  매도 가능 수량은 제안을 보낼 때 `stock_orders.capacity(..., "sell", None)`로 한 번 확인한다(0이면 제안하지 않음).
- 두 종류 모두 기간 5거래일, 속도 `patient`, `dry_run=true`.

## 메시지와 버튼

텔레그램 전용이다. 카카오 등 다른 채널로는 보내지 않는다. 종목 메시지로 매핑해서 답장하면 메모가 되게 한다.

```
💡 교체 매매 제안 — 삼성전자 → 삼성전자우
괴리율 25.1% (최근 1년 상위 12%, 기준 24.1%)
보유 삼성전자 100주 · 예상 매수 삼성전자우 약 126주
누르면 연습 모드로 5거래일 교체를 시작합니다. 실제 주문은 나가지 않습니다.
[전량 100주 연습] [절반 50주 연습]
[무시] [7일 끄기]
```

```
💡 분할 매수 제안 — 삼성전자우
괴리율 25.1% (최근 1년 상위 12%, 기준 24.1%)
보유 200주 · 현재가 70,000원
[20주 연습] [50주 연습]
[무시] [7일 끄기]
```

`callback_data`는 `sg:<suggestion_id>:<choice>`(64바이트 이하)이다. choice는 `q1`, `q2`(수량 선택지), `skip`, `mute`.

## 버튼 처리

`telegram_bot`이 `callback_query`도 받는다(`allowed_updates`에 추가). 메시지와 같은 보안 규칙을 쓴다:
- 등록된 개인 채팅이어야 한다.
- 보낸 사람이 그 채팅 주인이어야 한다.
- 한 계정에만 연결돼 있어야 한다.

처리 순서:
1. 제안 행이 그 계정 것인지, `pending`인지, 오늘(KST) 만든 것인지 확인한다. 아니면 "기한이 지났거나 이미 처리한 제안입니다."
2. `q1`/`q2`: 상태를 `accepting`으로 바꾸는 데 성공한 한 번만 생성 함수를 부른다(중복 탭 방지).
   - `switch`: `services.brokers.algo_switches.create(user, account_id, request, source="telegram")`.
     request는 2단계 POST 본문과 같다(`environment`는 계좌 값, `client_order_id=f"suggest-{id}"`).
   - `buy`: `services.brokers.algo_orders.create(user, account_id, request, source="telegram")`.
     request는 1단계 POST 본문과 같다(`client_order_id=f"suggest-{id}"`).
   - 성공하면 상태를 `accepted`로 바꾸고 결과 id를 저장한다. 실패(BrokerError)하면 `failed`로 바꾸고 사유를 답한다.
3. `skip`: `dismissed`, 같은 대상 3일 쉼. `mute`: `muted`, 같은 대상 7일 쉼.
4. 처리 뒤 원래 메시지의 버튼을 없애고(`editMessageReplyMarkup`) 결과를 답장한다. `answerCallbackQuery`는 항상 부른다.
   - 수락 답장: "연습 모드로 시작했습니다. 허브 주문 창에서 확인 후 실주문으로 전환하세요." + 주문 창 딥링크
     `/portfolio?order=<코드>&account=<account_id>&mode=algo|switch`.

## 데이터 모델

`algo_suggestions`

| 열 | 설명 |
|---|---|
| `suggestion_id` INTEGER PK | |
| `google_sub`, `account_id` | |
| `kind` | `switch`/`buy` |
| `target_key` | 같은 대상 판별: `switch:<sell>:<buy>`, `buy:<code>` |
| `stock_code`, `stock_name`, `pair_code`, `pair_name`, `pair_kind`, `sell_role` | |
| `param` REAL, `metric` REAL, `band` TEXT(JSON) | 보낸 시점 값 |
| `choices` TEXT(JSON) | `{"q1": 100, "q2": 50}` |
| `status` | `pending`/`accepting`/`accepted`/`failed`/`dismissed`/`muted`/`expired` |
| `result_kind`, `result_id` | `switch`/`algo`와 만든 id |
| `quiet_until` TEXT | 같은 대상을 다시 제안하지 않는 날(YYYYMMDD, 포함) |
| `message_ref` TEXT | 버튼을 지울 텔레그램 메시지(bot_key·chat_id·message_id JSON) |
| `created_at`, `decided_at` | |

인덱스: `(google_sub, target_key, created_at)`, `(google_sub, created_at)`.
"5일에 한 번"은 같은 `target_key`의 마지막 제안부터 5일, `quiet_until`이 있으면 그날까지다.
지난 `pending` 제안은 다음 날 첫 검사 때 `expired`로 바꾼다.

## 설정

`GET|PUT /api/orders/notify-settings`에 `suggest`(`user_settings.algo_suggest`, "0"이면 끔, 기본 켬)를 더한다.
포트폴리오 🔔 알림 패널의 체결 알림 설정 옆에 토글 "분할 주문·교체 매매 제안 (텔레그램)"을 단다.

## 실행

별도 백그라운드 작업 `nh-algo-suggestions`(lifespan)가 맡는다. `NH_ALGO_ORDERS=0`이거나 `NH_ALGO_SUGGEST=0`이면 띄우지 않는다.
5분마다 깨어나 거래일 09:30~14:50이고 마지막 검사에서 30분이 지났을 때만 검사한다. 사용자 하나의 예외가 루프를 멈추지 않게 한다.
경계는 `# noqa: BLE001`과 사유 주석으로 표시한다.

## 구현 메모

- 쿨다운은 대상(`target_key`)과 보유 종목(`stock_code`) 두 겹이다. 한 종목에서 제안을 하나 보내면 그 종목은 5일 동안
  다른 짝·다른 종류로도 다시 제안하지 않는다(`repo.is_stock_in_cooldown`). 검사 전과 발송 직전에 모두 확인한다.
- 사용자당 20짝 예산은 보유 종목 목록을 순환하며 쓴다. 프로세스 메모리의 `_scan_cursor`가 다음 회차 시작 위치를 기억해
  앞쪽 종목이 예산을 매번 다 써도 뒤쪽 종목이 다음 회차에 검사된다(재시작하면 처음부터).
- 같은 종목 안의 우선순위: `switch` > 밴드 극단도 > (지주사 매도일 때) 자회사 비중 > 보유 수량.
- 생성 실패 오류만 `failed`로 바꾸고, 예상 밖 예외는 텔레그램 봇의 콜백 실패 안내(`_notify_failure`)로 넘긴다.
