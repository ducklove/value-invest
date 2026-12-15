from datetime import date
from unittest.mock import AsyncMock, patch

import pytest
from _harness import seed_user
from starlette.requests import Request

from repositories import db as db_repo
from routes import portfolio_reports as reports_route
from services.portfolio import period_reports


def _request(path: str = "/api/portfolio/period-reports") -> Request:
    return Request({
        "type": "http",
        "method": "GET",
        "path": path,
        "headers": [],
        "query_string": b"",
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
        "scheme": "http",
    })


async def _seed_period_fixture():
    await seed_user("u1", "user@example.com", "User")
    db = await db_repo.get_db()
    await db.executemany(
        """
        INSERT INTO portfolio_snapshots
        (google_sub, date, total_value, total_invested, nav, total_units, fx_usdkrw)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        [
            ("u1", "2026-05-31", 1_000_000, 900_000, 1000.0, 1000.0, 1300.0),
            ("u1", "2026-06-10", 1_250_000, 1_100_000, 1050.0, 1047.619, 1320.0),
            ("u1", "2026-06-30", 1_400_000, 1_100_000, 1100.0, 1047.619, 1310.0),
        ],
    )
    await db.executemany(
        """
        INSERT INTO portfolio_stock_snapshots
        (google_sub, date, stock_code, market_value, group_name, quantity, unit_price, avg_price_krw, cost_basis)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            ("u1", "2026-05-31", "AAA", 700_000, "한국주식", 7, 100_000, 90_000, 630_000),
            ("u1", "2026-05-31", "BBB", 300_000, "해외주식", 3, 100_000, 80_000, 240_000),
            ("u1", "2026-06-30", "AAA", 900_000, "한국주식", 9, 100_000, 90_000, 810_000),
            ("u1", "2026-06-30", "CCC", 500_000, "해외주식", 5, 100_000, 100_000, 500_000),
        ],
    )
    await db.executemany(
        """
        INSERT INTO portfolio_cashflows
        (google_sub, date, type, amount, nav_at_time, units_change, memo, created_at, applied_snapshot_date)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            ("u1", "2026-06-15", "deposit", 200_000, 1050.0, 190.476, "monthly add", "2026-06-15T12:00:00", "2026-06-30"),
            ("u1", "2026-06-20", "withdrawal", 50_000, 1060.0, -47.169, "trim cash", "2026-06-20T12:00:00", "2026-06-30"),
        ],
    )
    await db.commit()


def test_cashflow_summary_uses_settlement_month_and_excludes_pending():
    rows = [
        {"id": 1, "date": "2026-05-31", "type": "deposit", "amount": 200_000, "applied_snapshot_date": "2026-06-01"},
        {"id": 2, "date": "2026-06-30", "type": "withdrawal", "amount": 50_000, "applied_snapshot_date": "2026-07-01"},
        {"id": 3, "date": "2026-06-15", "type": "deposit", "amount": 100_000, "applied_snapshot_date": None},
    ]
    summary = period_reports._cashflow_summary(rows, "2026-06-01", "2026-06-30")
    assert summary["count"] == 1
    assert summary["net_cashflow"] == 200_000
    assert summary["rows"][0]["applied_snapshot_date"] == "2026-06-01"


@pytest.mark.asyncio
async def test_monthly_period_report_builds_change_snapshot(temp_db):
    await _seed_period_fixture()

    with patch.object(period_reports, "today_kst_date", return_value=date(2026, 7, 1)):
        report = await period_reports.build_period_report("u1", "monthly", "2026-06")

    assert report["schema_version"] == 4
    assert report["period"]["type"] == "monthly"
    assert report["period"]["key"] == "2026-06"
    assert report["period"]["baseline_date"] == "2026-05-31"
    assert report["period"]["ending_snapshot_date"] == "2026-06-30"
    assert report["period"]["is_complete"] is True
    assert report["summary"]["nav_return_pct"] == 10.0
    assert report["summary"]["value_change"] == 400_000
    assert report["cashflows"]["net_cashflow"] == 150_000
    assert report["cashflows"]["count"] == 2
    assert report["risk"]["points"] == 3
    assert report["data_quality"]["status"] == "ok"

    composition = report["composition_changes"]
    comp_summary = composition["summary"]
    assert comp_summary["new_positions"] == 1
    assert comp_summary["closed_positions"] == 1
    assert comp_summary["increased_positions"] == 1
    assert comp_summary["buy_like_count"] == 2
    assert comp_summary["sell_like_count"] == 1
    assert comp_summary["gross_buy_value_estimate"] == 700_000
    assert comp_summary["gross_sell_value_estimate"] == 300_000
    assert comp_summary["net_trade_value_estimate"] == 400_000
    assert comp_summary["quantity_basis_count"] == 3
    assert composition["top_buys"][0]["stock_code"] == "CCC"
    assert composition["top_buys"][0]["activity"] == "new_position"
    assert composition["top_buys"][1]["stock_code"] == "AAA"
    assert composition["top_buys"][1]["quantity_change"] == 2
    assert composition["top_sells"][0]["stock_code"] == "BBB"
    assert composition["top_sells"][0]["activity"] == "closed_position"

    counts = report["holdings"]["changes"]["counts"]
    assert counts["added"] == 1
    assert counts["removed"] == 1
    assert counts["increased"] == 1
    added = [r for r in report["holdings"]["changes"]["all"] if r["status"] == "added"]
    removed = [r for r in report["holdings"]["changes"]["all"] if r["status"] == "removed"]
    assert added[0]["stock_code"] == "CCC"
    assert removed[0]["stock_code"] == "BBB"
    assert report["allocation"]["groups"][0]["group_name"] in {"한국주식", "해외주식"}
    assert report["source_hash"]


@pytest.mark.asyncio
async def test_period_report_includes_end_of_period_snapshot(temp_db):
    await _seed_period_fixture()

    with patch.object(period_reports, "today_kst_date", return_value=date(2026, 7, 1)):
        report = await period_reports.build_period_report("u1", "monthly", "2026-06")

    snapshot = report["holdings"]["end_snapshot"]
    assert snapshot["date"] == "2026-06-30"
    assert snapshot["position_count"] == 2
    assert snapshot["total_market_value"] == 1_400_000
    assert snapshot["total_cost_basis"] == 1_310_000
    assert snapshot["total_gain_value"] == 90_000

    # 평가액 내림차순 + 비중/손익까지 한 행에서 읽을 수 있어야 한다.
    codes = [row["stock_code"] for row in snapshot["positions"]]
    assert codes == ["AAA", "CCC"]
    top = snapshot["positions"][0]
    assert top["market_value"] == 900_000
    assert top["quantity"] == 9
    assert top["weight_pct"] == pytest.approx(64.2857, abs=1e-3)
    assert top["gain_value"] == 90_000
    assert top["gain_pct"] == pytest.approx(11.1111, abs=1e-3)
    assert snapshot["positions"][1]["gain_value"] == 0

    groups = {row["group_name"]: row for row in snapshot["groups"]}
    assert groups["한국주식"]["market_value"] == 900_000
    assert groups["해외주식"]["stock_count"] == 1

    md = period_reports.render_report_markdown(report)
    assert "## 기간 종료 스냅샷 (2026-06-30)" in md


@pytest.mark.asyncio
async def test_period_performance_breaks_years_into_months(temp_db):
    await seed_user("u1", "user@example.com", "User")
    db = await db_repo.get_db()
    await db.executemany(
        """
        INSERT INTO portfolio_snapshots
        (google_sub, date, total_value, total_invested, nav, total_units, fx_usdkrw)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        [
            ("u1", "2025-11-28", 1_000_000, 1_000_000, 1000.0, 1000.0, 1300.0),
            ("u1", "2025-12-31", 1_100_000, 1_000_000, 1100.0, 1000.0, 1300.0),
            ("u1", "2026-01-30", 1_210_000, 1_000_000, 1210.0, 1000.0, 1300.0),
            ("u1", "2026-02-27", 1_089_000, 1_000_000, 1089.0, 1000.0, 1300.0),
        ],
    )
    await db.commit()

    with patch.object(period_reports, "today_kst_date", return_value=date(2026, 3, 5)):
        out = await period_reports.period_performance("u1")

    years = {row["key"]: row for row in out["years"]}
    assert [row["key"] for row in out["years"]] == ["2026", "2025"]

    # 2026: 기준은 전년도 마지막 스냅샷(12-31) → 1089/1100 - 1 = -1%
    assert years["2026"]["baseline_date"] == "2025-12-31"
    assert years["2026"]["baseline_mode"] == "previous_close"
    assert years["2026"]["return_pct"] == pytest.approx(-1.0, abs=1e-6)
    assert years["2026"]["is_complete"] is False
    assert [m["key"] for m in years["2026"]["months"]] == ["2026-02", "2026-01"]
    assert years["2026"]["months"][1]["return_pct"] == pytest.approx(10.0, abs=1e-6)
    assert years["2026"]["months"][0]["return_pct"] == pytest.approx(-10.0, abs=1e-6)

    # 2025: 시작 전 스냅샷이 없어 기간 내 첫 스냅샷 기준(11-28) → +10%
    assert years["2025"]["baseline_mode"] == "first_snapshot_in_period"
    assert years["2025"]["return_pct"] == pytest.approx(10.0, abs=1e-6)
    assert years["2025"]["is_complete"] is True
    assert [m["key"] for m in years["2025"]["months"]] == ["2025-12", "2025-11"]
    assert years["2025"]["months"][0]["return_pct"] == pytest.approx(10.0, abs=1e-6)
    # 11월은 기준이 없어 기간 내 첫 스냅샷 자기 자신 → 0%
    assert years["2025"]["months"][1]["return_pct"] == pytest.approx(0.0, abs=1e-6)


@pytest.mark.asyncio
async def test_period_performance_route_returns_empty_without_snapshots(temp_db):
    await seed_user("u1", "user@example.com", "User")
    user = {"google_sub": "u1", "email": "user@example.com"}

    with patch("routes.portfolio_reports.get_current_user", AsyncMock(return_value=user)):
        out = await reports_route.get_period_report_performance(_request())

    assert out["years"] == []


def test_composition_changes_classifies_negative_quantity_as_futures_short():
    composition = period_reports._composition_changes(
        [
            {
                "stock_code": "BASE",
                "stock_name": "Base",
                "group_name": "기타",
                "market_value": 1_000_000,
                "quantity": 1,
                "unit_price": 1_000_000,
            },
        ],
        [
            {
                "stock_code": "BASE",
                "stock_name": "Base",
                "group_name": "기타",
                "market_value": 1_000_000,
                "quantity": 1,
                "unit_price": 1_000_000,
            },
            {
                "stock_code": "FUT1",
                "stock_name": "선물",
                "group_name": "파생",
                "market_value": 0,
                "quantity": -100,
                "unit_price": 5_000,
            },
        ],
    )

    short = composition["top_sells"][0]
    assert short["stock_code"] == "FUT1"
    assert short["activity"] == "futures_short"
    assert short["quantity_change"] == -100
    assert short["trade_value_estimate"] == -500_000
    assert short["end_weight_pct"] < 0
    assert composition["summary"]["futures_short_positions"] == 1
    assert composition["summary"]["sell_like_count"] == 1


@pytest.mark.asyncio
async def test_period_report_resolves_preferred_stock_snapshot_names(temp_db):
    await seed_user("u1", "user@example.com", "User")
    db = await db_repo.get_db()
    await db.executemany(
        """
        INSERT INTO portfolio_snapshots
        (google_sub, date, total_value, total_invested, nav, total_units, fx_usdkrw)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        [
            ("u1", "2026-05-31", 100_000, 90_000, 1000.0, 100.0, 1300.0),
            ("u1", "2026-06-30", 120_000, 90_000, 1100.0, 100.0, 1300.0),
        ],
    )
    await db.executemany(
        """
        INSERT INTO portfolio_stock_snapshots
        (google_sub, date, stock_code, market_value, group_name, quantity, unit_price, avg_price_krw, cost_basis)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            ("u1", "2026-05-31", "005935", 100_000, "한국주식", 10, 10_000, 9_000, 90_000),
            ("u1", "2026-06-30", "005935", 120_000, "한국주식", 10, 12_000, 9_000, 90_000),
        ],
    )
    await db.commit()

    resolver = AsyncMock(return_value="삼성전자우")
    with patch.object(period_reports.foreign, "resolve_name", new=resolver), \
            patch.object(period_reports, "today_kst_date", return_value=date(2026, 7, 1)):
        report = await period_reports.build_period_report("u1", "monthly", "2026-06")

    row = report["composition_changes"]["all"][0]
    assert row["stock_code"] == "005935"
    assert row["stock_name"] == "삼성전자우"
    resolver.assert_awaited_with("005935")


@pytest.mark.asyncio
async def test_period_report_save_list_and_route_contract(temp_db):
    await _seed_period_fixture()
    user = {"google_sub": "u1", "email": "user@example.com"}

    with patch.object(period_reports, "today_kst_date", return_value=date(2026, 7, 1)):
        saved = await period_reports.generate_and_save_period_report("u1", "monthly", "2026-06")

    assert saved["period_type"] == "monthly"
    assert saved["period_key"] == "2026-06"
    assert saved["report"]["summary"]["nav_return_pct"] == 10.0
    assert saved["report"]["composition_changes"]["summary"]["net_trade_value_estimate"] == 400_000
    assert "# 포트폴리오 기간 보고서" in saved["report_md"]
    assert "## 매수/매도 구성 변화" in saved["report_md"]

    listed = await period_reports.list_saved_period_reports("u1")
    assert listed[0]["period_key"] == "2026-06"
    assert listed[0]["nav_return_pct"] == 10.0

    with patch("routes.portfolio_reports.get_current_user", AsyncMock(return_value=user)):
        got = await reports_route.get_period_report("monthly", "2026-06", _request())
        periods = await reports_route.get_period_report_periods(_request())

    assert got["source_hash"] == saved["source_hash"]
    assert any(row["period_key"] == "2026-06" for row in periods["saved"])
    assert any(row["key"] == "2026-06" for row in periods["monthly"])


@pytest.mark.asyncio
async def test_generate_route_validates_and_saves(temp_db):
    await _seed_period_fixture()
    user = {"google_sub": "u1", "email": "user@example.com"}

    with patch.object(period_reports, "today_kst_date", return_value=date(2026, 7, 1)), \
            patch("routes.portfolio_reports.get_current_user", AsyncMock(return_value=user)):
        out = await reports_route.generate_period_report(
            _request(),
            {"period_type": "monthly", "period_key": "2026-06"},
        )

    assert out["period_type"] == "monthly"
    assert out["report"]["period"]["key"] == "2026-06"
    assert out["report"]["cashflows"]["net_cashflow"] == 150_000


def test_display_names_prefer_portfolio_then_history_and_derive_expired_futures():
    from services.portfolio import display_names

    current = {"AAA": "에이 (내 이름)", "KRFUT_KA4871000": "미래에셋증 F 202701"}
    history = {"AAA": "에이 옛이름", "BBB": "비비비", "KRFUT_KAC96C000": "한화 F 202612"}
    names = display_names.resolve(
        {"AAA", "BBB", "KRFUT_KA486B000", "KRFUT_KAC96C000", "KRFUT_KZZZ6B000", "ZZZ"}, current, history,
    )
    assert names["AAA"] == "에이 (내 이름)"
    assert names["BBB"] == "비비비"
    # 만기로 사라진 월물: 같은 상품(KA48)의 현재 월물 이름에서 월물만 바꾼다.
    assert names["KRFUT_KA486B000"] == "미래에셋증 F 202611"
    assert names["KRFUT_KAC96C000"] == "한화 F 202612"
    assert "KRFUT_KZZZ6B000" not in names and "ZZZ" not in names

    report = {"rows": [{"stock_code": "BBB", "stock_name": "BBB"}, {"stock_code": "ZZZ", "stock_name": "ZZZ"}],
              "top": {"stock_code": "AAA", "stock_name": "에이", "value": 1}}
    display_names.relabel(report, names)
    assert report["rows"][0]["stock_name"] == "비비비"
    assert report["rows"][1]["stock_name"] == "ZZZ"
    assert report["top"]["stock_name"] == "에이 (내 이름)"


@pytest.mark.asyncio
async def test_saved_period_report_reads_back_with_current_portfolio_names(temp_db):
    await _seed_period_fixture()
    db = await db_repo.get_db()
    # 보유 중인 AAA·CCC 는 포트폴리오 이름, 정리한 BBB 는 체결 원장의 이름을 쓴다.
    await db.executemany(
        "INSERT INTO user_portfolio (google_sub, stock_code, stock_name, quantity, avg_price, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [("u1", "AAA", "에이 원래", 9, 90_000, "2026-01-01", "2026-01-01"), ("u1", "CCC", "씨씨씨", 5, 100_000, "2026-01-01", "2026-01-01")],
    )
    await db.execute(
        "INSERT INTO portfolio_trades (google_sub, request_id, stock_code, fingerprint, result_json, created_at) VALUES (?, ?, ?, ?, ?, ?)",
        ("u1", "r1", "BBB", "f1", '{"stock_code": "BBB", "stock_name": "비 매도종목"}', "2026-06-20T00:00:00"),
    )
    await db.commit()

    with patch.object(period_reports, "today_kst_date", return_value=date(2026, 7, 1)), \
            patch.object(period_reports.foreign, "resolve_name", new=AsyncMock(return_value=None)):
        saved = await period_reports.generate_and_save_period_report("u1", "monthly", "2026-06")
    names = {row["stock_code"]: row["stock_name"] for row in saved["report"]["composition_changes"]["all"]}
    assert names == {"AAA": "에이 원래", "BBB": "비 매도종목", "CCC": "씨씨씨"}

    # 보고서를 만든 뒤 이름을 고쳐도 다시 읽으면 지금 이름이 보인다(JSON·마크다운 모두).
    await db.execute("UPDATE user_portfolio SET stock_name = ? WHERE google_sub = ? AND stock_code = ?", ("에이 새이름", "u1", "AAA"))
    await db.commit()
    got = await period_reports.get_saved_period_report("u1", "monthly", "2026-06")
    names = {row["stock_code"]: row["stock_name"] for row in got["report"]["composition_changes"]["all"]}
    assert names["AAA"] == "에이 새이름"
    assert got["source_hash"] == saved["source_hash"]
    assert "에이 새이름" in got["report_md"] and "에이 원래" not in got["report_md"]
