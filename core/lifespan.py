from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
from contextlib import AsyncExitStack, asynccontextmanager

import httpx
from fastapi import FastAPI

from core.config import AppSettings, load_environment
from core.errors import AppError
from core.runtime import RuntimeState, sd_notify, watchdog_loop

logger = logging.getLogger(__name__)


async def _stop_background_tasks(tasks: list[tuple[asyncio.Task, asyncio.Event | None]], *, timeout: float = 5.0):
    """중지 신호를 함께 보내고, 기한 뒤 취소한 작업까지 종료를 기다린다."""
    for task, stop in tasks:
        if stop is None:
            task.cancel()
        else:
            stop.set()
    if not tasks:
        return
    running = [task for task, _ in tasks]
    _, pending = await asyncio.wait(running, timeout=timeout)
    for task in pending:
        task.cancel()
    results = await asyncio.gather(*running, return_exceptions=True)
    for task, result in zip(running, results):
        if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
            logger.error("백그라운드 작업 종료 오류(%s): %s", task.get_name(), result,
                         exc_info=(type(result), result, result.__traceback__))


@asynccontextmanager
async def app_lifespan(app: FastAPI, settings: AppSettings, runtime: RuntimeState):
    """Application startup/shutdown orchestration.

    Feature modules are imported inside the lifecycle so this module remains
    infrastructure-only and does not freeze feature configuration before
    `load_environment()` has had a chance to run.
    """
    load_environment(settings.project_root)

    # 공유 httpx 클라이언트 매니저 — ``async with httpx.AsyncClient()`` 패턴을
    # 쓰던 외부 호출이 core/http.get_http_client() 로 전환한다. kis_proxy·
    # close_price(finance-pi)도 공유 클라이언트('kis_proxy'·'finance_pi')를 쓰고
    # 자체 rate-limit·쿨다운 회로만 유지한다. 둘의 init/close 훅은 호환용이다.
    from core import http as http_manager
    from core import observability
    from repositories import bootstrap, corp_codes
    from repositories import users as users_repo
    from services import household_history, screener_history
    from services.ai import config as ai_config
    from services.dart import client as dart_client
    from services.market.sources import close_price as close_price_client
    from services.market.sources import kis_keys as kis_key_manager
    from services.market.sources import kis_proxy as kis_proxy_client
    from services.market.sources import kis_ws as kis_ws_manager
    from services.notifications import alert_analysis
    from services.portfolio import insights as portfolio_insights

    kis_key_manager.load_keys()

    async with AsyncExitStack() as stack:
        stack.push_async_callback(http_manager.close_http_clients)
        await http_manager.init_http_clients()
        stack.push_async_callback(kis_proxy_client.close_client)
        await kis_proxy_client.init_client()
        stack.push_async_callback(close_price_client.close_client)
        await close_price_client.init_client()
        stack.push_async_callback(bootstrap.close_db)
        await bootstrap.init_db()
        # 스크리너 히스토리 수집 태스크(요청이 띄운 백그라운드 작업)가 닫힌 DB 에 쓰지
        # 않도록, LIFO 순서상 close_db 보다 먼저 멈춘다.
        stack.push_async_callback(screener_history.shutdown)
        # 알림 AI 분석(평가 패스가 띄운 후속 발송)도 같은 이유로 DB 를 닫기 전에 멈춘다.
        stack.push_async_callback(alert_analysis.shutdown)
        stack.push_async_callback(observability.flush_events)
        await ai_config.migrate_legacy_model_defaults()
        await users_repo.delete_expired_sessions()

        (settings.project_root / "data" / "pdf_cache").mkdir(parents=True, exist_ok=True)
        try:
            needs_corp_refresh = not await corp_codes.is_corp_codes_loaded() or await corp_codes.corp_codes_need_refresh()
        except (sqlite3.Error, AppError, httpx.HTTPError, OSError, ValueError) as exc:
            logger.error("corp_codes status check failed: %s", exc)
            needs_corp_refresh = False
        if needs_corp_refresh:
            logger.info("Refreshing corp_codes from DART")
            try:
                codes = await asyncio.wait_for(dart_client.fetch_corp_codes(), timeout=45)
                await corp_codes.save_corp_codes(codes)
                logger.info("Saved %d corp codes", len(codes))
            except asyncio.TimeoutError:
                logger.error("corp_codes download timed out; continuing with cached data")
            except (sqlite3.Error, AppError, httpx.HTTPError, OSError, ValueError) as exc:
                logger.error("corp_codes download failed: %s", exc)

        stack.push_async_callback(kis_ws_manager.stop_all)
        tasks: list[tuple[asyncio.Task, asyncio.Event | None]] = []
        app.state.background_tasks = tasks
        stack.push_async_callback(_stop_background_tasks, tasks)
        stack.callback(sd_notify, "STOPPING=1")
        watchdog_task = asyncio.create_task(watchdog_loop(runtime), name="watchdog")
        tasks.append((watchdog_task, None))

        household_stop = asyncio.Event()
        tasks.append((asyncio.create_task(
            household_history.run_daily(household_stop), name="household-daily",
        ), household_stop))

        insight_warmup_task = None
        if os.environ.get("PORTFOLIO_INSIGHT_STARTUP_WARMUP", "0") == "1":
            insight_warmup_task = asyncio.create_task(
                portfolio_insights.warm_asset_insight_common(
                    initial_delay_seconds=float(os.environ.get("PORTFOLIO_INSIGHT_WARMUP_DELAY_S", "90"))
                )
            )

            tasks.append((insight_warmup_task, None))

        from services.wiki import ingestion as wiki_ingestion
        wiki_stop = asyncio.Event()
        wiki_interval = float(os.environ.get("WIKI_INGEST_INTERVAL_S", "0"))
        wiki_task: asyncio.Task | None = None
        if wiki_interval > 0:
            wiki_task = asyncio.create_task(
                wiki_ingestion.run_background_loop(
                    wiki_stop,
                    interval_seconds=wiki_interval,
                    initial_delay_seconds=float(os.environ.get("WIKI_INGEST_INITIAL_DELAY_S", "60")),
                )
            )

            tasks.append((wiki_task, wiki_stop))

        from services.dart import report_review as dart_report_review
        dart_review_stop = asyncio.Event()
        dart_review_interval = float(os.environ.get("DART_REVIEW_INTERVAL_S", "0"))
        dart_review_task: asyncio.Task | None = None
        if dart_review_interval > 0:
            dart_review_task = asyncio.create_task(
                dart_report_review.run_background_loop(
                    dart_review_stop,
                    interval_seconds=dart_review_interval,
                    target_limit=int(os.environ.get("DART_REVIEW_TARGET_LIMIT", "12")),
                    initial_delay_seconds=float(os.environ.get("DART_REVIEW_INITIAL_DELAY_S", "90")),
                )
            )

            tasks.append((dart_review_task, dart_review_stop))

        obs_stop = asyncio.Event()
        obs_task = asyncio.create_task(
            observability.run_prune_loop(
                obs_stop,
                interval_seconds=float(os.environ.get("OBS_PRUNE_INTERVAL_S", str(6 * 3600))),
                max_age_days=int(os.environ.get("OBS_MAX_AGE_DAYS", "30")),
                max_rows=int(os.environ.get("OBS_MAX_ROWS", "100000")),
            )
        )

        tasks.append((obs_task, obs_stop))

        # Portfolio alert evaluation loop. Credentials are per-user (stored in
        # notification_channels), so there is no server-wide bot poller — the loop
        # just needs NOTIFY_ALERT_INTERVAL_S > 0; evaluate_user skips users without
        # an active channel.
        from services.notifications import engine as notify_engine

        notify_stop = asyncio.Event()
        alert_interval = float(os.environ.get("NOTIFY_ALERT_INTERVAL_S", "0"))
        notify_alert_task: asyncio.Task | None = None
        if alert_interval > 0:
            notify_alert_task = asyncio.create_task(
                notify_engine.run_alert_loop(
                    notify_stop,
                    interval_seconds=alert_interval,
                    initial_delay_seconds=float(os.environ.get("NOTIFY_ALERT_INITIAL_DELAY_S", "30")),
                )
            )
            tasks.append((notify_alert_task, notify_stop))

        # 양방향 텔레그램 비서: 등록된 봇마다 getUpdates long polling (공개 인바운드 없음).
        # TELEGRAM_BOT_POLL=0 이면 수신만 끈다(발송은 그대로).
        if os.environ.get("TELEGRAM_BOT_POLL", "1") != "0":
            from services.notifications import telegram_bot

            telegram_bot_stop = asyncio.Event()
            tasks.append((
                asyncio.create_task(
                    telegram_bot.run_loop(
                        telegram_bot_stop,
                        initial_delay_seconds=float(os.environ.get("TELEGRAM_BOT_POLL_INITIAL_DELAY_S", "20")),
                    ),
                    name="telegram-bot",
                ),
                telegram_bot_stop,
            ))

        from services.market import indicator_health

        indicator_stop = asyncio.Event()
        tasks.append((asyncio.create_task(indicator_health.run_loop(indicator_stop), name="market-indicators"), indicator_stop))

        from services.realtime.hub import get_hub
        realtime_stop = asyncio.Event()
        realtime_task = asyncio.create_task(get_hub().run(realtime_stop), name="realtime-quotes")
        tasks.append((realtime_task, realtime_stop))
        # Initialize the owner before account workers register user-scoped KIS sockets.
        await asyncio.sleep(0)

        from services.brokers.registry import all_adapters
        for adapter in all_adapters():
            broker_stop = asyncio.Event()
            tasks.append((asyncio.create_task(adapter.run(broker_stop), name=f"{adapter.definition.id}-accounts"), broker_stop))

        # NH 실현손익 원장은 화면 입력 없이 채운다. 0이면 수집만 멈추고 저장된 원장 조회는 유지한다.
        from services.brokers import realized_pnl
        realized_interval = float(os.environ.get("NH_REALIZED_PNL_INTERVAL_S", str(realized_pnl.DEFAULT_INTERVAL_SECONDS)))
        if realized_interval > 0:
            realized_stop = asyncio.Event()
            tasks.append((asyncio.create_task(realized_pnl.run_loop(realized_stop, interval_seconds=realized_interval), name="nh-realized-pnl"), realized_stop))

        # NH 체결 이력(매수·매도)은 화면을 열지 않아도 채운다. 0이면 수집만 멈추고 저장된 이력 조회는 유지한다.
        if os.environ.get("NH_TRADE_HISTORY", "1") != "0":
            from services.brokers import trade_history

            history_stop = asyncio.Event()
            tasks.append((asyncio.create_task(trade_history.run_loop(history_stop), name="nh-trade-history"), history_stop))

        # 분할 주문 실행기. NH_ALGO_ORDERS=0이면 새 주문을 내지 않는다(저장된 분할 주문 조회·제어는 유지).
        if os.environ.get("NH_ALGO_ORDERS", "1") != "0":
            from services.brokers import algo_orders

            algo_stop = asyncio.Event()
            tasks.append((asyncio.create_task(algo_orders.run_loop(algo_stop), name="nh-algo-orders"), algo_stop))

            # 분할 주문·교체 매매 텔레그램 제안. NH_ALGO_ORDERS=0 또는 NH_ALGO_SUGGEST=0이면 띄우지 않는다.
            if os.environ.get("NH_ALGO_SUGGEST", "1") != "0":
                from services.brokers import algo_suggestions

                suggest_stop = asyncio.Event()
                tasks.append(
                    (asyncio.create_task(algo_suggestions.run_loop(suggest_stop), name="nh-algo-suggestions"), suggest_stop)
                )

        sd_notify("READY=1")
        from services.quant.service import run_loop as run_quant

        quant_stop = asyncio.Event()
        tasks.append((asyncio.create_task(run_quant(quant_stop), name="quant-research"), quant_stop))
        from services.quant.scanner import run_loop as run_scanner

        scanner_stop = asyncio.Event()
        tasks.append((asyncio.create_task(run_scanner(scanner_stop), name="quant-scanner"), scanner_stop))
        yield
