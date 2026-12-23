"""Schema maintenance helpers shared across init_db / migrations.

cache.py 가 소유하던 스키마 보조 함수 중 동적 SQL 이 포함된 것을 분리해
(1) 식별자 allowlist 검증을 명시적으로 두고, (2) 향후 init_db 의 스키마
소유권을 이 모듈로 점진 이관할 수 있는 기반을 만든다.

보안 노트: ``_ensure_column`` 의 동적 SQL 은 테이블/컬럼 식별자를 문자열
보간으로 넣는다. 이 값들은 내부 하드코딩 상수(이 모듈과 cache.py init_db
에서만 호출)이므로 외부 입력이 들어오지 않아 SQL injection 경로는 없다.
그럼에도 식별자를 allowlist 로 제한해 "실수로 외부 값이 들어와도 거부"되게
만든다 — 방어적 품질 향상(ST-01 보조).
"""

from __future__ import annotations

import re

import aiosqlite

from core.cache import CACHE_NS_LATEST_REPORT, CACHE_NS_REPORT_LIST

ColumnSpec = tuple[str, str, str]

# SQLite 식별자 허용 패턴: ASCII 문자/숫자/밑줄. 한글 식별자는 쓰지 않으므로
# 이 패턴을 벗어나면 ValueError 로 거부한다. 테이블·컬럼명 모두에 적용.
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

CORE_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS futures_pair_choices (
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    stock_code TEXT NOT NULL,
    underlying_code TEXT NOT NULL,
    long_code TEXT,
    PRIMARY KEY (google_sub, stock_code)
);
CREATE TABLE IF NOT EXISTS quant_paper_accounts (
    google_sub TEXT PRIMARY KEY REFERENCES users(google_sub) ON DELETE CASCADE,
    state_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quant_paper_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_paper_events_user ON quant_paper_events(google_sub, id DESC);
CREATE TABLE IF NOT EXISTS quant_scanners (
    google_sub TEXT PRIMARY KEY REFERENCES users(google_sub) ON DELETE CASCADE,
    config_json TEXT NOT NULL, generation TEXT NOT NULL,
    progress_json TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS quant_scan_rows (
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    contract TEXT NOT NULL, payload_json TEXT NOT NULL,
    PRIMARY KEY(google_sub, contract)
);
CREATE TABLE IF NOT EXISTS quant_scan_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    contract TEXT NOT NULL, observed_at REAL NOT NULL, payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_scan_events_user ON quant_scan_events(google_sub, id DESC);
CREATE TABLE IF NOT EXISTS quant_basis_runs (
    id TEXT PRIMARY KEY,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    request_key TEXT NOT NULL,
    input_json TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    UNIQUE(google_sub, request_key)
);
CREATE TABLE IF NOT EXISTS quant_runs (
    id TEXT PRIMARY KEY,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    request_key TEXT NOT NULL,
    config_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('queued','running','succeeded','failed','cancelled')),
    result_json TEXT,
    snapshot_id TEXT,
    error TEXT,
    created_at REAL NOT NULL,
    started_at REAL,
    finished_at REAL,
    UNIQUE(google_sub,request_key)
);
CREATE INDEX IF NOT EXISTS idx_quant_runs_queue ON quant_runs(status,created_at);
CREATE TABLE IF NOT EXISTS quant_watches (
    run_id TEXT PRIMARY KEY REFERENCES quant_runs(id) ON DELETE CASCADE,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0,1)),
    created_at REAL NOT NULL,
    checked_at REAL,
    error TEXT
);
CREATE TABLE IF NOT EXISTS quant_observations (
    run_id TEXT NOT NULL REFERENCES quant_runs(id) ON DELETE CASCADE,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    market_date TEXT NOT NULL,
    observed_at REAL NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY(run_id,market_date)
);
CREATE TABLE IF NOT EXISTS quant_forward (
    run_id TEXT PRIMARY KEY REFERENCES quant_runs(id) ON DELETE CASCADE,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK(status IN ('active','stopped')),
    start_date TEXT NOT NULL,
    created_at REAL NOT NULL,
    checked_at REAL,
    stopped_at REAL,
    payload_json TEXT,
    error TEXT
);
CREATE TABLE IF NOT EXISTS corp_codes (
    stock_code TEXT PRIMARY KEY,
    corp_code TEXT NOT NULL,
    corp_name TEXT NOT NULL,
    modify_date TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS financial_data (
    stock_code TEXT NOT NULL,
    year INTEGER NOT NULL,
    report_date TEXT,
    revenue REAL,
    operating_profit REAL,
    net_income REAL,
    total_assets REAL,
    total_liabilities REAL,
    total_equity REAL,
    PRIMARY KEY (stock_code, year)
);

CREATE TABLE IF NOT EXISTS market_data (
    stock_code TEXT NOT NULL,
    year INTEGER NOT NULL,
    close_price REAL,
    per REAL,
    pbr REAL,
    eps REAL,
    bps REAL,
    dividend_per_share REAL,
    dividend_yield REAL,
    market_cap REAL,
    PRIMARY KEY (stock_code, year)
);

CREATE TABLE IF NOT EXISTS analysis_meta (
    stock_code TEXT PRIMARY KEY,
    corp_name TEXT NOT NULL,
    analyzed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS users (
    google_sub TEXT PRIMARY KEY,
    email TEXT NOT NULL,
    name TEXT NOT NULL,
    picture TEXT,
    email_verified INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    last_login_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS user_sessions (
    session_token_hash TEXT PRIMARY KEY,
    google_sub TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS user_recent_analyses (
    google_sub TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    viewed_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, stock_code),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE,
    FOREIGN KEY (stock_code) REFERENCES analysis_meta(stock_code) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS user_stock_preferences (
    google_sub TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    is_starred INTEGER NOT NULL DEFAULT 0,
    is_pinned INTEGER NOT NULL DEFAULT 0,
    sort_order INTEGER,
    note TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, stock_code),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS latest_report_cache (
    stock_code TEXT PRIMARY KEY,
    report_json TEXT NOT NULL,
    fetched_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS report_list_cache (
    stock_code TEXT PRIMARY KEY,
    reports_json TEXT NOT NULL,
    fetched_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cache_values (
    namespace TEXT NOT NULL,
    key TEXT NOT NULL,
    value_json TEXT NOT NULL,
    cached_at TEXT NOT NULL,
    expires_at TEXT,
    ttl_seconds REAL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (namespace, key)
);

CREATE INDEX IF NOT EXISTS idx_cache_values_expires
    ON cache_values(namespace, expires_at);

CREATE TABLE IF NOT EXISTS user_portfolio (
    google_sub TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT NOT NULL,
    quantity INTEGER NOT NULL DEFAULT 0,
    avg_price REAL NOT NULL DEFAULT 0,
    avg_price_currency TEXT NOT NULL DEFAULT 'KRW',
    sort_order INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, stock_code),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_groups (
    google_sub TEXT NOT NULL,
    group_name TEXT NOT NULL,
    sort_order INTEGER DEFAULT 0,
    is_default INTEGER DEFAULT 0,
    PRIMARY KEY (google_sub, group_name),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_tags (
    google_sub TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    tag TEXT NOT NULL,
    sort_order INTEGER DEFAULT 0,
    created_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, stock_code, tag),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE,
    FOREIGN KEY (google_sub, stock_code) REFERENCES user_portfolio(google_sub, stock_code) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_snapshots (
    google_sub TEXT NOT NULL,
    date TEXT NOT NULL,
    total_value REAL NOT NULL DEFAULT 0,
    total_invested REAL NOT NULL DEFAULT 0,
    nav REAL NOT NULL DEFAULT 1000,
    total_units REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (google_sub, date),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_cashflows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL,
    date TEXT NOT NULL,
    type TEXT NOT NULL,
    amount REAL NOT NULL,
    nav_at_time REAL,
    units_change REAL,
    applied_snapshot_date TEXT,
    memo TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_stock_snapshots (
    google_sub TEXT NOT NULL,
    date TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    market_value REAL NOT NULL DEFAULT 0,
    quantity REAL,
    unit_price REAL,
    avg_price_krw REAL,
    cost_basis REAL,
    PRIMARY KEY (google_sub, date, stock_code),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_group_snapshots (
    google_sub TEXT NOT NULL,
    date TEXT NOT NULL,
    group_name TEXT NOT NULL,
    market_value REAL NOT NULL DEFAULT 0,
    stock_count INTEGER NOT NULL DEFAULT 0,
    total_value REAL NOT NULL DEFAULT 0,
    weight_pct REAL,
    PRIMARY KEY (google_sub, date, group_name),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS portfolio_stock_weight_snapshots (
    google_sub TEXT NOT NULL,
    date TEXT NOT NULL,
    group_name TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT NOT NULL,
    market_value REAL NOT NULL DEFAULT 0,
    group_value REAL NOT NULL DEFAULT 0,
    total_value REAL NOT NULL DEFAULT 0,
    group_weight_pct REAL,
    portfolio_weight_pct REAL,
    PRIMARY KEY (google_sub, date, group_name, stock_code),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_stock_weight_snapshots_sub_group_date ON portfolio_stock_weight_snapshots(google_sub, group_name, date);

CREATE TABLE IF NOT EXISTS portfolio_intraday (
    google_sub TEXT NOT NULL,
    ts TEXT NOT NULL,
    total_value REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (google_sub, ts),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

-- DEPRECATED: 국민연금 데이터는 nps-tracker(별도 정적 대시보드)로 분리됐다.
-- 아래 두 테이블은 더 이상 기록되지 않으며, 과거 데이터 보존을 위해 drop만
-- 보류한 상태다(롤백 안전장치). 새 코드는 참조하지 말 것.
CREATE TABLE IF NOT EXISTS nps_holdings (
    date TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT NOT NULL,
    shares INTEGER NOT NULL,
    ownership_pct REAL NOT NULL DEFAULT 0,
    price REAL,
    market_value REAL,
    change_pct REAL,
    PRIMARY KEY (date, stock_code)
);

CREATE TABLE IF NOT EXISTS nps_snapshots (
    date TEXT NOT NULL PRIMARY KEY,
    total_value REAL NOT NULL DEFAULT 0,
    nav REAL NOT NULL DEFAULT 1000,
    total_count INTEGER NOT NULL DEFAULT 0,
    generated_html TEXT
);

CREATE TABLE IF NOT EXISTS user_settings (
    google_sub TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, key),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_portfolio_cashflows_sub ON portfolio_cashflows(google_sub, date);

CREATE TABLE IF NOT EXISTS ticker_map (
    stock_code TEXT PRIMARY KEY,
    resolved_ticker TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_corp_name ON corp_codes(corp_name);
CREATE INDEX IF NOT EXISTS idx_user_sessions_google_sub ON user_sessions(google_sub);
CREATE INDEX IF NOT EXISTS idx_user_recent_viewed_at ON user_recent_analyses(google_sub, viewed_at DESC);
CREATE INDEX IF NOT EXISTS idx_user_stock_prefs_rank ON user_stock_preferences(google_sub, is_pinned DESC, is_starred DESC, updated_at DESC);

-- Wiki / research-report pipeline.
-- PDFs are downloaded and parsed in the background. Keyed by content
-- hash so two URLs pointing at the same file share one row.
CREATE TABLE IF NOT EXISTS report_pdf_cache (
    pdf_sha1 TEXT PRIMARY KEY,
    stock_code TEXT NOT NULL,
    pdf_url TEXT NOT NULL,
    file_path TEXT,
    file_bytes INTEGER,
    parsed_text TEXT,
    parse_status TEXT NOT NULL,
    parse_error TEXT,
    downloaded_at TEXT,
    parsed_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_pdf_cache_stock ON report_pdf_cache(stock_code);
CREATE INDEX IF NOT EXISTS idx_pdf_cache_status ON report_pdf_cache(parse_status);

-- One LLM-generated wiki entry per summarized report.
CREATE TABLE IF NOT EXISTS stock_wiki_entries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    stock_code TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_ref TEXT NOT NULL,
    report_date TEXT,
    firm TEXT,
    title TEXT,
    recommendation TEXT,
    target_price REAL,
    summary_md TEXT NOT NULL,
    key_points_md TEXT,
    model TEXT,
    tokens_in INTEGER,
    tokens_out INTEGER,
    created_at TEXT NOT NULL,
    UNIQUE(stock_code, source_type, source_ref)
);
CREATE INDEX IF NOT EXISTS idx_wiki_stock_date ON stock_wiki_entries(stock_code, report_date DESC);

-- AI-generated reviews of the latest DART periodic filing. One row
-- is kept per stock/report so expensive report reads are reusable
-- across users until the next quarterly/half/annual report arrives.
CREATE TABLE IF NOT EXISTS dart_report_reviews (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    stock_code TEXT NOT NULL,
    corp_code TEXT,
    corp_name TEXT,
    rcept_no TEXT NOT NULL,
    report_name TEXT NOT NULL,
    report_date TEXT,
    primary_doc_chars INTEGER NOT NULL DEFAULT 0,
    comparison_reports_json TEXT NOT NULL DEFAULT '[]',
    review_json TEXT NOT NULL,
    review_md TEXT NOT NULL,
    model TEXT,
    tokens_in INTEGER,
    tokens_out INTEGER,
    cost_usd REAL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(stock_code, rcept_no)
);
CREATE INDEX IF NOT EXISTS idx_dart_report_reviews_stock
    ON dart_report_reviews(stock_code, report_date DESC);

-- FTS5 over wiki entries for retrieval. contentless=yes would work
-- too but keeping it synced to the content table gives us UPDATE
-- support. Triggers below sync INSERT/UPDATE/DELETE.
CREATE VIRTUAL TABLE IF NOT EXISTS stock_wiki_fts USING fts5(
    stock_code UNINDEXED,
    title,
    summary_md,
    key_points_md,
    content='stock_wiki_entries',
    content_rowid='id'
);
CREATE TRIGGER IF NOT EXISTS stock_wiki_fts_insert
    AFTER INSERT ON stock_wiki_entries BEGIN
    INSERT INTO stock_wiki_fts(rowid, stock_code, title, summary_md, key_points_md)
    VALUES (new.id, new.stock_code, new.title, new.summary_md, new.key_points_md);
END;
CREATE TRIGGER IF NOT EXISTS stock_wiki_fts_delete
    AFTER DELETE ON stock_wiki_entries BEGIN
    INSERT INTO stock_wiki_fts(stock_wiki_fts, rowid, stock_code, title, summary_md, key_points_md)
    VALUES ('delete', old.id, old.stock_code, old.title, old.summary_md, old.key_points_md);
END;
CREATE TRIGGER IF NOT EXISTS stock_wiki_fts_update
    AFTER UPDATE ON stock_wiki_entries BEGIN
    INSERT INTO stock_wiki_fts(stock_wiki_fts, rowid, stock_code, title, summary_md, key_points_md)
    VALUES ('delete', old.id, old.stock_code, old.title, old.summary_md, old.key_points_md);
    INSERT INTO stock_wiki_fts(rowid, stock_code, title, summary_md, key_points_md)
    VALUES (new.id, new.stock_code, new.title, new.summary_md, new.key_points_md);
END;

-- 해외 종목 + 수동 override 배당. 한국 market_data 파이프라인은
-- 해외 티커를 커버하지 않으므로 yfinance 의 trailingAnnualDividendRate
-- 를 긁어와 KRW 환산 후 저장. source='manual' 인 row 는 관리자가
-- 직접 입력한 값이라 auto refresh 가 덮어쓰지 않는다 (ON CONFLICT
-- ... WHERE source != 'manual' 로 강제).
CREATE TABLE IF NOT EXISTS foreign_dividends (
    stock_code   TEXT PRIMARY KEY,
    dps_native   REAL,
    currency     TEXT,
    dps_krw      REAL,
    source       TEXT NOT NULL,
    manual_note  TEXT,
    fetched_at   TEXT NOT NULL
);

-- 우선주 배당금 — 공유 Google Sheet 의 Data!AI 컬럼 (연간 주당
-- 배당 원화). market_data 파이프라인은 보통주 코드만 인덱싱하므로
-- 우선주는 기존엔 보통주 값으로 근사할 수밖에 없었는데, 실제
-- 우선주 배당은 보통주 + 프리미엄이라 정확한 값이 시트에 들어있음.
-- services/dividends/preferred.py 가 주기적으로 fetch 해서 upsert.
CREATE TABLE IF NOT EXISTS preferred_dividends (
    stock_code          TEXT PRIMARY KEY,
    dividend_per_share  REAL,
    source_name         TEXT,
    common_code         TEXT,
    sheet_year          INTEGER,
    fetched_at          TEXT NOT NULL
);

-- Structured event log for in-app observability. Each subsystem
-- writes short status rows here (snapshot ticks, wiki ingest
-- results, external API failures, LLM calls, etc.) so the admin
-- dashboard can show what actually happened without parsing
-- systemd journal. Capped by TTL + row-count to stay tiny.
CREATE TABLE IF NOT EXISTS system_events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT NOT NULL,
    level       TEXT NOT NULL,        -- 'info' | 'warning' | 'error'
    source      TEXT NOT NULL,        -- 'snapshot_nav' | 'wiki_ingestion' | 'openrouter' | ...
    kind        TEXT NOT NULL,        -- 'tick_ok' | 'api_failure' | 'ingest_summary' | ...
    stock_code  TEXT,                 -- nullable — only for stock-scoped events
    details     TEXT                  -- JSON blob, schema per (source, kind)
);
CREATE INDEX IF NOT EXISTS idx_system_events_ts ON system_events(ts DESC);
CREATE INDEX IF NOT EXISTS idx_system_events_source_ts ON system_events(source, ts DESC);
CREATE INDEX IF NOT EXISTS idx_system_events_level_ts ON system_events(level, ts DESC);

-- Runtime admin settings. Secret values are still stored locally, but
-- API responses must only expose masked metadata. This lets the admin
-- rotate OpenRouter keys and model profiles without redeploying.
CREATE TABLE IF NOT EXISTS app_settings (
    key         TEXT PRIMARY KEY,
    value       TEXT NOT NULL,
    is_secret   INTEGER NOT NULL DEFAULT 0,
    updated_by  TEXT,
    updated_at  TEXT NOT NULL
);

-- AI usage ledger for cost and latency visibility by feature/model.
CREATE TABLE IF NOT EXISTS ai_usage_events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    ts            TEXT NOT NULL,
    google_sub    TEXT,
    feature       TEXT NOT NULL,
    model         TEXT NOT NULL,
    model_profile TEXT,
    input_tokens  INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    cost_usd      REAL NOT NULL DEFAULT 0,
    latency_ms    INTEGER,
    ok            INTEGER NOT NULL DEFAULT 1,
    error         TEXT
);
CREATE INDEX IF NOT EXISTS idx_ai_usage_ts ON ai_usage_events(ts DESC);
CREATE INDEX IF NOT EXISTS idx_ai_usage_feature_ts ON ai_usage_events(feature, ts DESC);

CREATE TABLE IF NOT EXISTS portfolio_period_reports (
    google_sub TEXT NOT NULL,
    period_type TEXT NOT NULL,
    period_key TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    start_date TEXT NOT NULL,
    end_date TEXT NOT NULL,
    baseline_date TEXT,
    report_json TEXT NOT NULL,
    report_md TEXT NOT NULL DEFAULT '',
    source_hash TEXT NOT NULL,
    generated_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, period_type, period_key),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_portfolio_period_reports_user_updated
    ON portfolio_period_reports(google_sub, updated_at DESC);

-- Cached daily market briefs. Public briefs use google_sub='public';
-- authenticated rows are per user because the 관심목록/portfolio
-- evidence bundle is user-specific.
CREATE TABLE IF NOT EXISTS daily_market_briefs (
    google_sub    TEXT NOT NULL,
    brief_date    TEXT NOT NULL,
    source_hash   TEXT NOT NULL,
    payload_json  TEXT NOT NULL,
    markdown      TEXT NOT NULL,
    model         TEXT,
    tokens_in     INTEGER,
    tokens_out    INTEGER,
    cost_usd      REAL,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    PRIMARY KEY (google_sub, brief_date)
);
CREATE INDEX IF NOT EXISTS idx_daily_market_briefs_updated
    ON daily_market_briefs(updated_at DESC);

-- Daily closing prices for market benchmarks we overlay on the NAV
-- chart (KOSPI / SP500 / GOLD / ...). Keyed by (code, date) so a
-- re-download is a no-op upsert. Populated by services/portfolio/benchmark_history —
-- lazy backfill on first query + nightly increment from snapshot_nav.
CREATE TABLE IF NOT EXISTS benchmark_daily (
    code        TEXT NOT NULL,
    date        TEXT NOT NULL,
    close       REAL NOT NULL,
    source      TEXT NOT NULL,
    fetched_at  TEXT NOT NULL,
    PRIMARY KEY (code, date)
);

-- Q&A history: audit log + per-user rate limit source.
CREATE TABLE IF NOT EXISTS stock_qa_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    question TEXT NOT NULL,
    answer_md TEXT,
    source_ids TEXT,
    model TEXT,
    tokens_in INTEGER,
    tokens_out INTEGER,
    cost_usd REAL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_qa_user_time ON stock_qa_history(google_sub, created_at DESC);

-- Research insight board: a lightweight journal for backtest results,
-- strategy experiments, and the author's interpretation. It is not
-- tied to the built-in backtest menu; external/manual results can be
-- pasted in as structured summary + optional raw payload.
CREATE TABLE IF NOT EXISTS insight_posts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL,
    title TEXT NOT NULL,
    insight_md TEXT NOT NULL,
    source_type TEXT NOT NULL DEFAULT 'manual',
    result_summary_json TEXT NOT NULL DEFAULT '{}',
    result_payload_json TEXT,
    tags_json TEXT NOT NULL DEFAULT '[]',
    visibility TEXT NOT NULL DEFAULT 'public',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_insight_posts_created ON insight_posts(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_insight_posts_user_created ON insight_posts(google_sub, created_at DESC);

-- Notification channels: per-user delivery targets. channel is e.g.
-- 'telegram' (and later 'kakao'); config_json holds channel-specific
-- payload (telegram: {"chat_id":..., "username":...}). verified=1 once
-- the bot link handshake captured a real chat_id.
CREATE TABLE IF NOT EXISTS notification_channels (
    google_sub TEXT NOT NULL,
    channel TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    config_json TEXT NOT NULL DEFAULT '{}',
    verified INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, channel),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

-- One-shot codes for the Telegram bot auto-link handshake. The
-- getUpdates poller maps an incoming `/start <code>` back to the user
-- who generated it, then deletes the row.
CREATE TABLE IF NOT EXISTS notification_links (
    code TEXT PRIMARY KEY,
    google_sub TEXT NOT NULL,
    channel TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

-- Portfolio alert rules + edge-trigger state. scope='stock' uses
-- stock_code; scope='portfolio' aggregates NAV / daily change. `armed`
-- prevents re-sending every tick: it drops to 0 when fired and re-arms
-- to 1 once the condition is no longer met.
CREATE TABLE IF NOT EXISTS portfolio_alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL,
    scope TEXT NOT NULL,
    stock_code TEXT,
    alert_type TEXT NOT NULL,
    threshold REAL NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    note TEXT NOT NULL DEFAULT '',
    important INTEGER NOT NULL DEFAULT 0,
    ai_analysis INTEGER NOT NULL DEFAULT 0,
    armed INTEGER NOT NULL DEFAULT 1,
    last_triggered_at TEXT,
    last_value REAL,
    state_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_portfolio_alerts_user ON portfolio_alerts(google_sub, enabled);

CREATE TABLE IF NOT EXISTS pending_portfolio_alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    alert_id INTEGER NOT NULL REFERENCES portfolio_alerts(id) ON DELETE CASCADE,
    channel TEXT NOT NULL,
    event_key TEXT NOT NULL,
    message TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    UNIQUE(google_sub, channel, event_key)
);
CREATE INDEX IF NOT EXISTS idx_pending_portfolio_alerts_user ON pending_portfolio_alerts(google_sub, id);

-- Physical-delivery de-duplication. Alert state is per user/rule, but
-- migrated or duplicate accounts can point at the same real chat/app.
-- This suppresses the same semantic alert to the same target per day.
CREATE TABLE IF NOT EXISTS notification_delivery_dedupe (
    channel TEXT NOT NULL,
    target_key TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    sent_date TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (channel, target_key, dedupe_key, sent_date)
);

-- 경제캘린더 이벤트 구독: 사용자가 특정 지표 발표(zeroin index_id)에 대해
-- '결과치(actual) 발표 시 알림'을 신청한 것. fired=1 로 엣지 트리거(결과
-- 발표 시 1회만 발송). event_date 는 폴링 윈도우·스테일 정리에 쓴다.
CREATE TABLE IF NOT EXISTS economic_calendar_subscriptions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL,
    event_id TEXT NOT NULL,
    event_date TEXT NOT NULL,
    event_datetime TEXT,
    country TEXT,
    country_name TEXT,
    event TEXT,
    importance TEXT,
    forecast TEXT,
    previous TEXT,
    fired INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(google_sub, event_id),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_econ_cal_subs_pending ON economic_calendar_subscriptions(fired, event_date);

CREATE TABLE IF NOT EXISTS economic_calendar_alert_rules (
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    country TEXT NOT NULL,
    min_importance TEXT NOT NULL CHECK(min_importance IN ('all', 'mid', 'high')),
    starts_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, country)
);

-- 리밸런싱 목표 비중: scope='stock'(target_key=종목코드) 또는
-- scope='group'(target_key=그룹명) 단위 목표 비중(%)과 드리프트 허용
-- 오차(%p). CRUD 는 repositories/rebalance_targets.py 소유.
CREATE TABLE IF NOT EXISTS rebalance_targets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL,
    scope TEXT NOT NULL,
    target_key TEXT NOT NULL,
    target_weight_pct REAL NOT NULL,
    tolerance_pct REAL NOT NULL DEFAULT 5.0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(google_sub, scope, target_key),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_rebalance_targets_user ON rebalance_targets(google_sub);

-- 투자 일지: 매수/매도/메모 판단의 '이유'를 기록하고 나중에 결과와
-- 함께 복기한다. price_at_entry/target_price_at_entry 는 작성 시점
-- 스냅샷(없으면 NULL). 항목은 append-only — note 만 수정 가능, 삭제
-- 허용. CRUD 는 repositories/journal.py 소유.
CREATE TABLE IF NOT EXISTS investment_journal (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    entry_type TEXT NOT NULL,
    note TEXT NOT NULL,
    price_at_entry REAL,
    quantity REAL,
    target_price_at_entry REAL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_investment_journal_user_stock ON investment_journal(google_sub, stock_code);

-- 포트폴리오 액션 보드 검토 큐: 서버가 매번 재계산하는 액션
-- (리밸런싱 이탈, 연결 프로젝트 신호 등)에 대해 사용자가
-- 처리완료/무시/다시검토 상태를 남긴다. 액션 본문은 파생 데이터라
-- 저장하지 않고 안정 키만 보관한다.
CREATE TABLE IF NOT EXISTS portfolio_action_reviews (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL,
    action_key TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    note TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(google_sub, action_key),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_portfolio_action_reviews_user_status
    ON portfolio_action_reviews(google_sub, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS portfolio_accounts (
    account_id TEXT PRIMARY KEY,
    google_sub TEXT NOT NULL,
    name TEXT NOT NULL,
    type TEXT NOT NULL DEFAULT 'general',
    sort_order INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(google_sub, name),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_portfolio_accounts_user
    ON portfolio_accounts(google_sub, sort_order);

CREATE TABLE IF NOT EXISTS account_holdings (
    google_sub TEXT NOT NULL,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    stock_code TEXT NOT NULL,
    stock_name TEXT NOT NULL,
    quantity REAL NOT NULL,
    avg_price REAL NOT NULL,
    avg_price_currency TEXT NOT NULL DEFAULT 'KRW',
    currency TEXT NOT NULL DEFAULT 'KRW',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, account_id, stock_code)
);
CREATE TABLE IF NOT EXISTS account_holdings_initialized (
    google_sub TEXT PRIMARY KEY REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS broker_credentials (
    credential_id TEXT PRIMARY KEY,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    secret_ciphertext TEXT NOT NULL,
    key_fingerprint TEXT NOT NULL UNIQUE,
    token_ciphertext TEXT,
    token_expires_at REAL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS broker_account_links (
    account_id TEXT PRIMARY KEY REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    credential_id TEXT NOT NULL REFERENCES broker_credentials(credential_id),
    account_ciphertext TEXT NOT NULL,
    account_fingerprint TEXT NOT NULL,
    account_mask TEXT NOT NULL,
    environment TEXT NOT NULL,
    include_overseas INTEGER NOT NULL DEFAULT 1,
    last_sync_at TEXT,
    sync_error TEXT,
    balances_json TEXT NOT NULL DEFAULT '{}',
    UNIQUE(credential_id, account_fingerprint, environment)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_broker_account_owner
    ON broker_account_links(google_sub, account_fingerprint, environment);

-- 가계 단위 통합 자산. 주식 포트폴리오는 실시간 평가액을 중복 저장하지
-- 않고 프런트에서 자동 합산하며, 이 표에는 부동산·예적금·연금·부채 등
-- 포트폴리오 밖의 자산만 보관한다.
CREATE TABLE IF NOT EXISTS broker_transactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    source_revision TEXT NOT NULL,
    data_json TEXT NOT NULL,
    kind TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    revision INTEGER NOT NULL DEFAULT 1,
    baseline INTEGER NOT NULL DEFAULT 1,
    projected_flow REAL NOT NULL DEFAULT 0,
    income_krw REAL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(google_sub, source_key)
);
CREATE INDEX IF NOT EXISTS idx_broker_transactions_account ON broker_transactions(google_sub, account_id, id);
CREATE TABLE IF NOT EXISTS broker_transaction_notes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    transaction_id INTEGER NOT NULL REFERENCES broker_transactions(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    reason TEXT NOT NULL,
    changed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS broker_cashflow_links (
    cashflow_id INTEGER PRIMARY KEY REFERENCES portfolio_cashflows(id),
    transaction_id INTEGER NOT NULL REFERENCES broker_transactions(id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS broker_activity_state (
    account_id TEXT PRIMARY KEY,
    google_sub TEXT NOT NULL,
    account_fingerprint TEXT NOT NULL,
    started_at TEXT NOT NULL,
    last_import_at TEXT,
    error TEXT
);

-- 거래번호가 없는 잔고 차이는 거래 원장과 분리하여 관측 구간으로 보존한다.
CREATE TABLE IF NOT EXISTS broker_cash_review_state (
    account_id TEXT PRIMARY KEY REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    fingerprint TEXT NOT NULL,
    started_at TEXT NOT NULL,
    last_at TEXT NOT NULL,
    cash_json TEXT NOT NULL,
    baseline_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS broker_cash_reviews (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    fingerprint TEXT NOT NULL,
    from_at TEXT NOT NULL,
    to_at TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount REAL NOT NULL,
    unexplained REAL NOT NULL,
    positions_changed INTEGER NOT NULL DEFAULT 0,
    category TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    revision INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_broker_cash_reviews_user ON broker_cash_reviews(google_sub, account_id, id);
CREATE TABLE IF NOT EXISTS broker_cash_review_notes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    review_id INTEGER NOT NULL REFERENCES broker_cash_reviews(id) ON DELETE CASCADE,
    amount REAL NOT NULL,
    category TEXT NOT NULL,
    reason TEXT NOT NULL,
    changed_at TEXT NOT NULL
);
-- 거래번호 없는 NH 수입은 사유 대조용 일별 합계로만 저장한다. 수익·입출금 원장이 아니다.
CREATE TABLE IF NOT EXISTS broker_cash_review_evidence (
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    fingerprint TEXT NOT NULL,
    booked_date TEXT NOT NULL,
    date TEXT NOT NULL,
    currency TEXT NOT NULL,
    kind TEXT NOT NULL,
    amount REAL NOT NULL,
    PRIMARY KEY (google_sub,account_id,fingerprint,booked_date,date,currency,kind)
);
-- 사유 대조 합계의 구성 금액. 증권사 거래번호를 만들거나 수익 원장을 생성하지 않는다.
CREATE TABLE IF NOT EXISTS broker_cash_review_evidence_details (
    google_sub TEXT NOT NULL,
    account_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    booked_date TEXT NOT NULL,
    date TEXT NOT NULL,
    currency TEXT NOT NULL,
    kind TEXT NOT NULL,
    parts_json TEXT NOT NULL,
    PRIMARY KEY (google_sub,account_id,fingerprint,booked_date,date,currency,kind),
    FOREIGN KEY (google_sub,account_id,fingerprint,booked_date,date,currency,kind)
        REFERENCES broker_cash_review_evidence ON DELETE CASCADE
);
-- NH 기간 손익 응답의 정규화 사본. 계좌번호 원문을 넣지 않으며 잔고·현금·NAV를 바꾸지 않는다.
-- 일자·국가·통화(해외)와 종목(국내) 묶음 group_key 단위로 교체해 재조회가 멱등이다.
CREATE TABLE IF NOT EXISTS broker_realized_pnl (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    account_fingerprint TEXT NOT NULL,
    source_key TEXT NOT NULL,
    group_key TEXT NOT NULL,
    market TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    stock_code TEXT NOT NULL DEFAULT '',
    symbol TEXT NOT NULL DEFAULT '',
    stock_name TEXT NOT NULL DEFAULT '',
    nation_code TEXT NOT NULL DEFAULT '',
    currency TEXT NOT NULL,
    sell_quantity REAL,
    sell_native REAL,
    realized_native REAL,
    sell_krw REAL,
    realized_krw REAL,
    issues_json TEXT NOT NULL DEFAULT '[]',
    data_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    UNIQUE(google_sub, source_key)
);
CREATE INDEX IF NOT EXISTS idx_broker_realized_pnl_group ON broker_realized_pnl(google_sub, account_fingerprint, group_key);
CREATE INDEX IF NOT EXISTS idx_broker_realized_pnl_date ON broker_realized_pnl(google_sub, trade_date);
-- 계좌·연도·구분(domestic·overseas·income)별 수집 상태. digests_json으로 바뀐 묶음만 다시 조회한다.
CREATE TABLE IF NOT EXISTS broker_realized_pnl_state (
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    year INTEGER NOT NULL,
    market TEXT NOT NULL,
    account_fingerprint TEXT NOT NULL,
    digests_json TEXT NOT NULL DEFAULT '{}',
    broker_total REAL,
    last_success_at TEXT,
    attempted_at TEXT,
    failed_attempts INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    PRIMARY KEY (account_id, year, market)
);

-- NH 체결 이력(services/brokers/trade_history.py). 일자·종목·매매구분별 합계이며 잔고·현금·NAV를 바꾸지 않는다.
-- 국내 trade_date는 주문일, 해외는 증권사 거래내역의 처리일(결제일)이다.
CREATE TABLE IF NOT EXISTS broker_trade_fills (
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    account_fingerprint TEXT NOT NULL,
    market TEXT NOT NULL CHECK (market IN ('domestic', 'overseas')),
    trade_date TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    symbol TEXT NOT NULL,
    stock_name TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    currency TEXT NOT NULL,
    quantity REAL NOT NULL,
    amount REAL NOT NULL,
    fills INTEGER NOT NULL,
    PRIMARY KEY (google_sub, account_fingerprint, market, trade_date, stock_code, symbol, side, currency)
);
CREATE INDEX IF NOT EXISTS idx_broker_trade_fills_recent ON broker_trade_fills(google_sub, trade_date);
-- 국내 체결을 조회한 날짜. fetched_at의 날짜가 trade_date보다 뒤면 확정이라 다시 조회하지 않는다.
CREATE TABLE IF NOT EXISTS broker_trade_days (
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    account_fingerprint TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, account_fingerprint, trade_date)
);

-- NH 주식선물 롤오버 주문 원장(services/brokers/futures_rollover.py). 전송 전에 기록하고
-- 응답을 모르는 주문은 unknown으로 남긴다. 같은 주문을 자동 재전송하지 않는다.
CREATE TABLE IF NOT EXISTS futures_rollovers (
    rollover_id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    environment TEXT NOT NULL CHECK (environment IN ('live', 'mock')),
    mode TEXT NOT NULL CHECK (mode IN ('spread', 'legs')),
    position_side TEXT NOT NULL CHECK (position_side IN ('long', 'short')),
    underlying_code TEXT NOT NULL,
    underlying_name TEXT NOT NULL,
    near_code TEXT NOT NULL,
    far_code TEXT NOT NULL,
    near_month TEXT NOT NULL,
    far_month TEXT NOT NULL,
    multiplier REAL NOT NULL,
    requested_qty INTEGER NOT NULL CHECK (requested_qty > 0),
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_futures_rollovers_account ON futures_rollovers(google_sub, account_id, rollover_id);
CREATE TABLE IF NOT EXISTS futures_rollover_orders (
    order_id INTEGER PRIMARY KEY AUTOINCREMENT,
    rollover_id INTEGER NOT NULL REFERENCES futures_rollovers(rollover_id) ON DELETE CASCADE,
    leg TEXT NOT NULL CHECK (leg IN ('spread', 'close', 'open')),
    contract TEXT NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    price REAL NOT NULL,
    condition TEXT NOT NULL CHECK (condition IN ('ioc', 'day')),
    order_date TEXT NOT NULL,
    broker_order_no TEXT,
    cancel_order_no TEXT,
    state TEXT NOT NULL CHECK (state IN ('sending', 'pending', 'final', 'rejected', 'unknown')),
    filled_qty INTEGER NOT NULL DEFAULT 0,
    fill_price REAL,
    message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_futures_rollover_orders_parent ON futures_rollover_orders(rollover_id);

-- 외부 프로젝트가 주문 API를 호출할 때 쓰는 키. 원문은 발급 응답에서 한 번만 보여 주고 해시만 둔다.
CREATE TABLE IF NOT EXISTS order_api_keys (
    key_id TEXT PRIMARY KEY,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    key_hint TEXT NOT NULL,
    max_order_amount INTEGER NOT NULL CHECK (max_order_amount > 0),
    daily_order_limit INTEGER NOT NULL CHECK (daily_order_limit > 0),
    created_at TEXT NOT NULL,
    last_used_at TEXT,
    revoked_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_order_api_keys_user ON order_api_keys(google_sub, created_at);

-- 국내주식 주문 원장. 전송 전에 행을 먼저 쓰고, 접수 여부를 모르면 unknown으로 남겨 재전송하지 않는다.
CREATE TABLE IF NOT EXISTS broker_orders (
    order_id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    environment TEXT NOT NULL CHECK (environment IN ('live', 'mock')),
    source TEXT NOT NULL,
    api_key_id TEXT,
    client_order_id TEXT,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    order_type TEXT NOT NULL CHECK (order_type IN ('limit', 'market')),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    price REAL,
    order_date TEXT NOT NULL,
    venue TEXT NOT NULL DEFAULT 'KRX',
    broker_order_no TEXT,
    child_order_nos TEXT,
    state TEXT NOT NULL CHECK (state IN ('sending', 'accepted', 'rejected', 'unknown', 'cancelled')),
    message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_broker_orders_account ON broker_orders(google_sub, account_id, order_date);
CREATE UNIQUE INDEX IF NOT EXISTS idx_broker_orders_client ON broker_orders(google_sub, source, client_order_id)
    WHERE client_order_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_broker_orders_source ON broker_orders(google_sub, source);

-- 분할 주문. 자식 주문은 broker_orders(source='algo:<algo_id>')에 남고, 체결 수량은 algo_order_fills에 모은다.
CREATE TABLE IF NOT EXISTS algo_orders (
    algo_id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    environment TEXT NOT NULL CHECK (environment IN ('live', 'mock')),
    source TEXT NOT NULL,
    client_order_id TEXT,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    side TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    target_quantity INTEGER NOT NULL CHECK (target_quantity > 0),
    start_date TEXT NOT NULL,
    end_date TEXT NOT NULL,
    limit_kind TEXT NOT NULL,
    limit_param REAL NOT NULL,
    speed TEXT NOT NULL CHECK (speed IN ('patient', 'normal')),
    max_participation_pct REAL NOT NULL DEFAULT 5,
    vwap_guard INTEGER NOT NULL DEFAULT 1,
    max_amount REAL,
    dry_run INTEGER NOT NULL DEFAULT 1,
    state TEXT NOT NULL CHECK (state IN ('active', 'paused', 'completed', 'expired', 'stopped')),
    pause_reason TEXT,
    filled_quantity INTEGER NOT NULL DEFAULT 0,
    filled_amount REAL NOT NULL DEFAULT 0,
    day_date TEXT,
    day_start_filled INTEGER NOT NULL DEFAULT 0,
    summary_date TEXT,
    last_action_at TEXT,
    last_decision TEXT,
    switch_id INTEGER,
    leg TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_algo_orders_user ON algo_orders(google_sub, account_id, state);
CREATE INDEX IF NOT EXISTS idx_algo_orders_state ON algo_orders(state);
CREATE UNIQUE INDEX IF NOT EXISTS idx_algo_orders_client ON algo_orders(google_sub, source, client_order_id)
    WHERE client_order_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS algo_order_fills (
    order_id INTEGER PRIMARY KEY REFERENCES broker_orders(order_id) ON DELETE CASCADE,
    algo_id INTEGER NOT NULL REFERENCES algo_orders(algo_id) ON DELETE CASCADE,
    filled INTEGER NOT NULL DEFAULT 0,
    amount REAL NOT NULL DEFAULT 0,
    settled INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_algo_order_fills_algo ON algo_order_fills(algo_id);

CREATE TABLE IF NOT EXISTS algo_order_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    algo_id INTEGER NOT NULL REFERENCES algo_orders(algo_id) ON DELETE CASCADE,
    at TEXT NOT NULL,
    kind TEXT NOT NULL,
    message TEXT NOT NULL,
    price REAL,
    quantity INTEGER
);
CREATE INDEX IF NOT EXISTS idx_algo_order_events_algo ON algo_order_events(algo_id, event_id);

-- 교체 매매(분할 주문 2단계). 두 다리(sell_algo_id, buy_algo_id)를 묶어 실현 조건과 미매칭 한도를 지킨다.
CREATE TABLE IF NOT EXISTS algo_switches (
    switch_id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    environment TEXT NOT NULL CHECK (environment IN ('live', 'mock')),
    source TEXT NOT NULL,
    client_order_id TEXT,
    pair_kind TEXT NOT NULL CHECK (pair_kind IN ('pref_spread', 'holding_nav')),
    pair_id TEXT NOT NULL,
    sell_role TEXT NOT NULL,
    buy_role TEXT NOT NULL,
    sell_code TEXT NOT NULL,
    sell_name TEXT,
    buy_code TEXT NOT NULL,
    buy_name TEXT,
    param REAL NOT NULL,
    sell_algo_id INTEGER NOT NULL REFERENCES algo_orders(algo_id),
    buy_algo_id INTEGER NOT NULL REFERENCES algo_orders(algo_id),
    speed TEXT NOT NULL CHECK (speed IN ('patient', 'normal')),
    dry_run INTEGER NOT NULL DEFAULT 1,
    start_date TEXT NOT NULL,
    end_date TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'paused', 'completed', 'expired', 'stopped')),
    pause_reason TEXT,
    summary_date TEXT,
    last_decision TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_algo_switches_user ON algo_switches(google_sub, account_id, state);
CREATE INDEX IF NOT EXISTS idx_algo_switches_state ON algo_switches(state);
CREATE UNIQUE INDEX IF NOT EXISTS idx_algo_switches_client ON algo_switches(google_sub, source, client_order_id)
    WHERE client_order_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS household_assets (
    asset_id TEXT NOT NULL,
    google_sub TEXT NOT NULL,
    category TEXT NOT NULL,
    name TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT 'household',
    amount INTEGER NOT NULL DEFAULT 0,
    retirement_eligible INTEGER NOT NULL DEFAULT 0,
    sort_order INTEGER NOT NULL DEFAULT 0,
    valuation_date TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, asset_id),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_household_assets_user
    ON household_assets(google_sub, sort_order);

CREATE TABLE IF NOT EXISTS household_retirement_profiles (
    google_sub TEXT PRIMARY KEY,
    household_type TEXT NOT NULL DEFAULT 'couple',
    current_age INTEGER,
    retirement_age INTEGER NOT NULL DEFAULT 65,
    plan_to_age INTEGER NOT NULL DEFAULT 90,
    monthly_spending INTEGER NOT NULL DEFAULT 2981000,
    monthly_public_pension INTEGER NOT NULL DEFAULT 0,
    monthly_other_income INTEGER NOT NULL DEFAULT 0,
    monthly_contribution INTEGER NOT NULL DEFAULT 0,
    annual_return_pct REAL NOT NULL DEFAULT 4.0,
    inflation_pct REAL NOT NULL DEFAULT 2.0,
    include_portfolio INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS household_daily_snapshots (
    google_sub TEXT NOT NULL,
    date TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (google_sub, date),
    FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
);

-- 텔레그램 양방향 비서: 봇이 보낸 종목 메시지 → 종목코드. 사용자가 그 메시지에
-- 답장하면 해당 종목 메모에 덧붙인다. bot_key 는 봇 토큰의 sha256 앞부분(토큰
-- 원문은 저장하지 않음) — message_id 는 봇·채팅별 번호라 키에 함께 둔다. 30일 지난
-- 행은 services/notifications/telegram_bot.py 수신 루프가 정리한다.
CREATE TABLE IF NOT EXISTS telegram_message_refs (
    bot_key TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    message_id INTEGER NOT NULL,
    google_sub TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (bot_key, chat_id, message_id)
);
CREATE INDEX IF NOT EXISTS idx_telegram_message_refs_created ON telegram_message_refs(created_at);

-- 분할 주문·교체 매매 텔레그램 제안(3단계). 봇 버튼 클릭 시 소유자·당일·중복 탭을 검증한다.
CREATE TABLE IF NOT EXISTS algo_suggestions (
    suggestion_id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES portfolio_accounts(account_id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('switch', 'buy')),
    target_key TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    pair_code TEXT,
    pair_name TEXT,
    pair_kind TEXT NOT NULL,
    sell_role TEXT,
    param REAL NOT NULL,
    metric REAL NOT NULL,
    band TEXT,
    choices TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'accepting', 'accepted', 'failed', 'dismissed', 'muted', 'expired')),
    result_kind TEXT,
    result_id INTEGER,
    quiet_until TEXT,
    message_ref TEXT,
    created_at TEXT NOT NULL,
    decided_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_algo_suggestions_target
    ON algo_suggestions(google_sub, target_key, created_at);
CREATE INDEX IF NOT EXISTS idx_algo_suggestions_user_created
    ON algo_suggestions(google_sub, created_at);
"""


async def create_core_schema(db: aiosqlite.Connection) -> None:
    """Create the core application tables and indexes if they do not exist."""
    await db.executescript(CORE_SCHEMA_SQL)
    await db.executescript(INVESTMENT_INSIGHTS_SCHEMA_SQL)
    await drop_redundant_pk_indexes(db)


# 과거 스키마가 만들던 인덱스 중 PRIMARY KEY 자동 인덱스(sqlite_autoindex_*)와
# 완전히 같거나 그 leftmost prefix 라서 조회에는 쓸모없고 쓰기 증폭만 일으키던
# 것들. CREATE 문은 CORE_SCHEMA_SQL 에서 제거했고, 기존 DB 에서는 아래
# drop_redundant_pk_indexes() 가 테이블의 실제 PK 를 확인한 뒤에만 지운다.
# (index, table, indexed columns)
REDUNDANT_PK_INDEXES: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("idx_intraday_sub_ts", "portfolio_intraday", ("google_sub", "ts")),  # PK (google_sub, ts)
    ("idx_portfolio_snapshots_sub_date", "portfolio_snapshots", ("google_sub", "date")),  # PK (google_sub, date)
    ("idx_stock_snapshots_sub_date", "portfolio_stock_snapshots", ("google_sub", "date")),  # PK (google_sub, date, stock_code)
    ("idx_group_snapshots_sub_date", "portfolio_group_snapshots", ("google_sub", "date")),  # PK (google_sub, date, group_name)
    ("idx_nps_holdings_date", "nps_holdings", ("date",)),  # PK (date, stock_code)
    ("idx_benchmark_daily_code_date", "benchmark_daily", ("code", "date")),  # PK (code, date)
)


async def _pk_index_columns(db: aiosqlite.Connection, table: str) -> list[tuple[str, int, str]] | None:
    """Key columns (name, desc, collation) of the table's PRIMARY KEY autoindex."""
    table = _validate_identifier(table, kind="table")
    async with db.execute(f"PRAGMA index_list({table})") as cursor:
        indexes = await cursor.fetchall()
    for row in indexes:
        # (seq, name, unique, origin, partial)
        name, origin, partial = row[1], row[3], row[4]
        if origin != "pk" or partial:
            continue
        async with db.execute(f"PRAGMA index_xinfo({_validate_identifier(name, kind='index')})") as cursor:
            info = await cursor.fetchall()
        # (seqno, cid, name, desc, coll, key)
        return [(r[2], r[3], r[4]) for r in info if r[5] == 1]
    return None


async def _index_columns(db: aiosqlite.Connection, index: str) -> list[tuple[str, int, str]] | None:
    index = _validate_identifier(index, kind="index")
    async with db.execute(f"PRAGMA index_xinfo({index})") as cursor:
        info = await cursor.fetchall()
    if not info:
        return None
    return [(r[2], r[3], r[4]) for r in info if r[5] == 1]


async def drop_redundant_pk_indexes(db: aiosqlite.Connection) -> list[str]:
    """Drop REDUNDANT_PK_INDEXES whose columns are a leftmost prefix of the PK.

    Idempotent. Each index is dropped only when (1) it exists on the expected
    table with exactly the expected plain (ASC, BINARY, non-partial) key
    columns and (2) the table's actual PRIMARY KEY autoindex starts with the
    same columns — so an old DB whose table predates the PK keeps its index.
    Returns the names actually dropped.
    """
    dropped: list[str] = []
    for index, table, columns in REDUNDANT_PK_INDEXES:
        async with db.execute(
            "SELECT tbl_name, sql FROM sqlite_master WHERE type = 'index' AND name = ?",
            (index,),
        ) as cursor:
            row = await cursor.fetchone()
        if row is None or row[0] != table or " WHERE " in str(row[1] or "").upper():
            continue
        wanted = [(col, 0, "BINARY") for col in columns]
        if await _index_columns(db, index) != wanted:
            continue
        pk_columns = await _pk_index_columns(db, table)
        if not pk_columns or pk_columns[: len(wanted)] != wanted:
            continue
        await db.execute(f"DROP INDEX IF EXISTS {_validate_identifier(index, kind='index')}")
        dropped.append(index)
    return dropped


INVESTMENT_INSIGHTS_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS investment_theses (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    journal_entry_id INTEGER REFERENCES investment_journal(id) ON DELETE SET NULL,
    stock_code TEXT NOT NULL,
    thesis TEXT NOT NULL,
    invalidation TEXT NOT NULL,
    metric TEXT NOT NULL,
    operator TEXT NOT NULL,
    threshold REAL,
    deadline TEXT,
    evidence_url TEXT,
    archived INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_theses_user ON investment_theses(google_sub, archived);
CREATE TABLE IF NOT EXISTS investment_thesis_checks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    thesis_id INTEGER NOT NULL REFERENCES investment_theses(id) ON DELETE CASCADE,
    fingerprint TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    checked_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_thesis_checks ON investment_thesis_checks(thesis_id, id DESC);
CREATE TABLE IF NOT EXISTS portfolio_income_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    date TEXT NOT NULL,
    stock_code TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL CHECK(kind IN ('dividend', 'fee')),
    amount_krw REAL NOT NULL CHECK(amount_krw > 0),
    memo TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_income_events_user_date ON portfolio_income_events(google_sub, date);
CREATE TABLE IF NOT EXISTS portfolio_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    request_id TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(google_sub, request_id)
);
CREATE INDEX IF NOT EXISTS idx_portfolio_trades_user_id ON portfolio_trades(google_sub, id DESC);
CREATE TABLE IF NOT EXISTS portfolio_dividend_receipts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    request_id TEXT NOT NULL,
    source_key TEXT,
    stock_code TEXT NOT NULL,
    income_event_id INTEGER REFERENCES portfolio_income_events(id),
    applied_snapshot_date TEXT,
    fingerprint TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(google_sub, request_id),
    UNIQUE(google_sub, source_key)
);
CREATE INDEX IF NOT EXISTS idx_dividend_receipts_user_id ON portfolio_dividend_receipts(google_sub, id DESC);
CREATE TABLE IF NOT EXISTS portfolio_distributions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    google_sub TEXT NOT NULL REFERENCES users(google_sub) ON DELETE CASCADE,
    request_id TEXT NOT NULL,
    date TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount REAL NOT NULL CHECK(amount > 0),
    amount_krw REAL NOT NULL CHECK(amount_krw > 0),
    applied_snapshot_date TEXT,
    fingerprint TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(google_sub, request_id)
);
CREATE INDEX IF NOT EXISTS idx_distributions_user_date ON portfolio_distributions(google_sub, date);
"""

# Columns that were added after the original CREATE TABLE definitions. Keeping
# the list here makes init_db's migration surface explicit while the larger
# table-creation script is still being split out of cache.py.
CORE_COLUMN_MIGRATIONS: tuple[ColumnSpec, ...] = (
    # 국내주식 주문 시장(SOR·KRX·NXT)과 SOR 자주문번호(KRX·NXT, 쉼표 구분). 이전 주문은 모두 KRX였다.
    ("broker_orders", "venue", "TEXT NOT NULL DEFAULT 'KRX'"),
    ("broker_orders", "child_order_nos", "TEXT"),
    # 교체 매매(분할 주문 2단계) 다리 식별 열. 일반 분할 주문은 NULL.
    ("algo_orders", "switch_id", "INTEGER"),
    ("algo_orders", "leg", "TEXT"),
    ("broker_cash_reviews", "source_json", "TEXT NOT NULL DEFAULT '{}'"),
    ("broker_cash_review_state", "trade_json", "TEXT NOT NULL DEFAULT '{}'"),
    ("broker_cash_reviews", "trade_amount", "REAL"),
    ("broker_cash_reviews", "settlement_delta", "REAL"),
    ("broker_cash_reviews", "review_after", "TEXT"),
    ("broker_cash_reviews", "cash_basis", "REAL"),
    ("broker_cash_reviews", "minor_limit_native", "REAL"),
    ("broker_credentials", "provider", "TEXT NOT NULL DEFAULT 'namuh'"),
    ("broker_account_links", "provider", "TEXT NOT NULL DEFAULT 'namuh'"),
    ("broker_account_links", "product", "TEXT NOT NULL DEFAULT 'stocks'"),
    ("portfolio_accounts", "broker_snapshot_json", "TEXT NOT NULL DEFAULT '{}'"),
    ("portfolio_accounts", "holding_order_json", "TEXT"),
    ("portfolio_snapshots", "distribution_per_unit", "REAL NOT NULL DEFAULT 0"),
    ("portfolio_snapshots", "return_factor", "REAL NOT NULL DEFAULT 1"),
    ("portfolio_stock_snapshots", "currency", "TEXT"),
    ("portfolio_stock_snapshots", "fx_rate", "REAL"),
    ("corp_codes", "modify_date", "TEXT"),
    ("financial_data", "report_date", "TEXT"),
    ("market_data", "dividend_per_share", "REAL"),
    ("analysis_meta", "payload_json", "TEXT"),
    ("user_stock_preferences", "sort_order", "INTEGER"),
    ("user_stock_preferences", "starred_order", "INTEGER"),
    ("user_portfolio", "currency", "TEXT DEFAULT 'KRW'"),
    ("user_portfolio", "avg_price_currency", "TEXT NOT NULL DEFAULT 'KRW'"),
    ("user_portfolio", "group_name", "TEXT"),
    ("user_portfolio", "benchmark_code", "TEXT"),
    ("user_portfolio", "stock_name_custom", "INTEGER NOT NULL DEFAULT 0"),
    # Manual target override fields.
    ("user_portfolio", "target_price", "REAL"),
    ("user_portfolio", "target_price_disabled", "INTEGER NOT NULL DEFAULT 0"),
    ("user_portfolio", "target_price_formula", "TEXT"),
    ("user_portfolio", "dividend_per_share_override", "REAL"),
    ("users", "is_admin", "INTEGER NOT NULL DEFAULT 0"),
    ("users", "password_hash", "TEXT"),
    ("users", "password_updated_at", "TEXT"),
    ("users", "google_identity_sub", "TEXT"),
    # Notification edge-trigger and priority flags.
    ("portfolio_alerts", "state_json", "TEXT NOT NULL DEFAULT '{}'"),
    ("portfolio_alerts", "important", "INTEGER NOT NULL DEFAULT 0"),
    # 조건 충족 시 AI 원인 분석을 후속 메시지로 함께 받을지.
    ("portfolio_alerts", "ai_analysis", "INTEGER NOT NULL DEFAULT 0"),
    ("economic_calendar_subscriptions", "automatic", "INTEGER NOT NULL DEFAULT 0"),
    # 증권사 거래내역 가져오기 연속 실패 횟수·마지막 시도 시각(자동 재조회 백오프).
    ("broker_activity_state", "failed_attempts", "INTEGER NOT NULL DEFAULT 0"),
    ("broker_activity_state", "attempted_at", "TEXT"),
    # 이 입출금의 유닛이 어느 날짜 정산의 total_units 에 반영됐는지.
    # NULL = 미반영 (다음 정산이 date <= 정산일 조건으로 집어간다).
    # 없던 시절에는 '정산일 == date 정확 일치 + 그날 첫 정산'에서만 유닛이
    # 반영돼 주말/정산 후/소급 입력분이 영구 유실됐다 (NAV 가짜 점프).
    ("portfolio_cashflows", "applied_snapshot_date", "TEXT"),
    ("portfolio_cashflows", "reversal_of_id", "INTEGER"),
    ("portfolio_cashflows", "cancelled_at", "TEXT"),
    ("portfolio_cashflows", "account_id", "TEXT"),
    ("portfolio_snapshots", "fx_usdkrw", "REAL"),
    ("portfolio_snapshots", "cashflow_cutoff_at", "TEXT"),
    ("portfolio_snapshots", "price_basis", "TEXT NOT NULL DEFAULT 'legacy_latest'"),
    ("portfolio_stock_snapshots", "group_name", "TEXT"),
    ("portfolio_stock_snapshots", "quantity", "REAL"),
    ("portfolio_stock_snapshots", "unit_price", "REAL"),
    ("portfolio_stock_snapshots", "avg_price_krw", "REAL"),
    ("portfolio_stock_snapshots", "cost_basis", "REAL"),
    # 정산 시각에 시세를 못 받아 직전 스냅샷 값으로 채운 행 표시. 이 플래그가
    # 있어야 신선도 점검이 '오늘 날짜의 이전값 복사본'을 최신으로 오인하지 않는다.
    ("portfolio_stock_snapshots", "priced_from_fallback", "INTEGER NOT NULL DEFAULT 0"),
    ("portfolio_groups", "default_type", "TEXT"),
    # Multi-account phase 1. Nullable by design; uniqueness across
    # (google_sub, account_id, stock_code) is deferred to a later table rebuild.
    ("user_portfolio", "account_id", "TEXT"),
    # 롱숏 페어: 숏(음수 수량) 행이 같은 사용자의 롱 종목 코드를 가리킨다.
    # 페어된 숏은 롱의 그룹을 따라가고 자체 태그를 가질 수 없다.
    ("user_portfolio", "pair_long_code", "TEXT"),
    # 보유종목 표의 자유 메모 (기본 숨김 컬럼). 종목별 투자일지
    # (investment_journal) 와 달리 한 줄짜리 표시용 메모다.
    ("user_portfolio", "memo", "TEXT"),
    # 가계 자산 평가일(YYYY-MM-DD, nullable)과 노후계획 포트폴리오 합산 여부.
    ("household_assets", "valuation_date", "TEXT"),
    ("household_retirement_profiles", "include_portfolio", "INTEGER NOT NULL DEFAULT 1"),
)


def _validate_identifier(value: str, *, kind: str) -> str:
    """동적 SQL 에 들어갈 식별자를 allowlist 패턴으로 검증한다.

    허용 패턴을 벗어나면 ValueError — 이 함수의 호출부는 내부 상수만 쓰므로
    정상이라면 절대 발생하지 않는다. 외부 입력이 섞여 들어오는 실수를
    컴파일 타임에 가깝게 막기 위한 방어막.
    """
    if not isinstance(value, str) or not _IDENTIFIER_RE.match(value):
        raise ValueError(f"invalid {kind} identifier: {value!r}")
    return value


async def ensure_column(db: aiosqlite.Connection, table: str, column: str, definition: str) -> None:
    """Add ``column`` to ``table`` if it does not already exist.

    ``table``/``column`` are internal constants; both are validated against an
    identifier allowlist before interpolation (defense-in-depth — no external
    input reaches here). ``definition`` is a type/default fragment like
    ``"TEXT NOT NULL DEFAULT '{}'"`` and is also part of DDL, so it is passed
    through as-is by design (call sites are all hardcoded).

    ``PRAGMA table_info`` 는 각 행이 (cid, name, type, notnull, dflt_value, pk)
    순서의 튜플 또는 Row. row_factory 설정과 무관하게 동작하도록 name 은
    인덱스 1 로 추출한다(aiosqlite Row 도 인덱스 접근 지원).
    """
    table = _validate_identifier(table, kind="table")
    column = _validate_identifier(column, kind="column")
    cursor = await db.execute(f"PRAGMA table_info({table})")
    rows = await cursor.fetchall()
    existing = {row[1] for row in rows}  # row[1] == name
    if column not in existing:
        await db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


async def ensure_columns(db: aiosqlite.Connection, columns: tuple[ColumnSpec, ...]) -> None:
    """Apply a sequence of idempotent ADD COLUMN migrations."""
    for table, column, definition in columns:
        await ensure_column(db, table, column, definition)


async def _migrate_household_assets_pk(db: aiosqlite.Connection) -> bool:
    """Upgrade legacy household_assets(asset_id PK) to composite PK(google_sub, asset_id)."""
    cursor = await db.execute("PRAGMA table_info(household_assets)")
    cols = await cursor.fetchall()
    if not cols:
        return False
    pk_cols = [row[1] for row in sorted((r for r in cols if r[5] > 0), key=lambda r: r[5])]
    if pk_cols == ["google_sub", "asset_id"]:
        return False
    if pk_cols != ["asset_id"]:
        raise ValueError("Unexpected household_assets primary key")
    await db.execute("SAVEPOINT household_assets_migration")
    try:
        await _copy_legacy_household_assets(db)
    except BaseException:
        await db.execute("ROLLBACK TO household_assets_migration")
        raise
    finally:
        await db.execute("RELEASE household_assets_migration")
    return True


async def _copy_legacy_household_assets(db: aiosqlite.Connection) -> None:
    # valuation_date has already been added by ensure_columns.
    await db.execute(
        """
        CREATE TABLE household_assets__v2 (
            asset_id TEXT NOT NULL,
            google_sub TEXT NOT NULL,
            category TEXT NOT NULL,
            name TEXT NOT NULL,
            owner TEXT NOT NULL DEFAULT 'household',
            amount INTEGER NOT NULL DEFAULT 0,
            retirement_eligible INTEGER NOT NULL DEFAULT 0,
            sort_order INTEGER NOT NULL DEFAULT 0,
            valuation_date TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (google_sub, asset_id),
            FOREIGN KEY (google_sub) REFERENCES users(google_sub) ON DELETE CASCADE
        )
        """
    )
    await db.execute(
        """
        INSERT INTO household_assets__v2
            (asset_id, google_sub, category, name, owner, amount,
             retirement_eligible, sort_order, valuation_date, created_at, updated_at)
        SELECT asset_id, google_sub, category, name, owner, amount,
               retirement_eligible, sort_order, valuation_date, created_at, updated_at
        FROM household_assets
        """
    )
    await db.execute("DROP TABLE household_assets")
    await db.execute("ALTER TABLE household_assets__v2 RENAME TO household_assets")
    await db.execute(
        "CREATE INDEX IF NOT EXISTS idx_household_assets_user "
        "ON household_assets(google_sub, sort_order)"
    )


async def apply_core_column_migrations(db: aiosqlite.Connection) -> None:
    """Apply init_db's legacy ADD COLUMN and table-key migrations."""
    await ensure_columns(db, CORE_COLUMN_MIGRATIONS)
    await _migrate_household_assets_pk(db)


async def backfill_legacy_cache_values(db: aiosqlite.Connection) -> None:
    """Promote older per-feature cache tables into the unified cache table."""
    await db.execute(
        """
        INSERT OR IGNORE INTO cache_values
            (namespace, key, value_json, cached_at, expires_at, ttl_seconds, updated_at)
        SELECT ?, stock_code, report_json, fetched_at, NULL, NULL, fetched_at
        FROM latest_report_cache
        """,
        (CACHE_NS_LATEST_REPORT,),
    )
    await db.execute(
        """
        INSERT OR IGNORE INTO cache_values
            (namespace, key, value_json, cached_at, expires_at, ttl_seconds, updated_at)
        SELECT ?, stock_code, reports_json, fetched_at, NULL, NULL, fetched_at
        FROM report_list_cache
        """,
        (CACHE_NS_REPORT_LIST,),
    )
