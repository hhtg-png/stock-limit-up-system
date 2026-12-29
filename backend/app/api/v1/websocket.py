"""
WebSocket路由
"""
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Query
from typing import Optional
import contextlib
import json
import asyncio
from datetime import datetime, date, time as time_type
import uuid

from app.database import async_session_maker
from app.core.websocket_manager import manager
from app.services.continuous_ladder_service import continuous_ladder_service
from app.services.edge_tts_service import edge_tts_service
from app.services.realtime_limit_up_service import realtime_limit_up_service
from app.services.realtime_limit_up_alert_tracker import RealtimeLimitUpAlertTracker
from app.services.realtime_limit_up_stream_tracker import RealtimeLimitUpStreamTracker
from app.services.tdx_news_realtime_tracker import TdxNewsRealtimeTracker
from app.services.tdx_news_sources import public_market_news_provider
from app.services.tdx_plugin_service import tdx_plugin_service
from app.utils.time_utils import now_cn, today_cn
from app.utils.trade_date import is_a_share_trading_day
from loguru import logger

router = APIRouter()

# 实时涨停列表/播报 watcher
realtime_alert_tracker = RealtimeLimitUpAlertTracker()
realtime_stream_tracker = RealtimeLimitUpStreamTracker()
tdx_news_realtime_tracker = TdxNewsRealtimeTracker()
realtime_sync_task: Optional[asyncio.Task] = None
tdx_news_sync_task: Optional[asyncio.Task] = None
tdx_stock_move_cache_tasks: set[asyncio.Task] = set()
REALTIME_HOT_SYNC_INTERVAL = 0.25
REALTIME_HOT_POOL_MAX_CACHE_AGE = 0.25
REALTIME_HOT_FETCH_TIMEOUT = 0.8
REALTIME_RICH_SYNC_INTERVAL = 3
REALTIME_RICH_POOL_MAX_CACHE_AGE = 2
REALTIME_SYNC_IDLE_INTERVAL = 30
TDX_NEWS_SYNC_INTERVAL = 5
TDX_NEWS_SYNC_LIMIT = 80
TDX_NEWS_BROADCAST_LIMIT = 10
TDX_NEWS_TTS_WARM_LIMIT = 3
TDX_NEWS_TTS_WARM_TIMEOUT = 3
TDX_LIMIT_UP_REASON_REFRESH_TIMEOUT = 0.45


@router.websocket("/ws/realtime")
async def websocket_endpoint(
    websocket: WebSocket,
    client_id: Optional[str] = Query(None)
):
    """WebSocket实时数据连接"""
    # 生成客户端ID
    if not client_id:
        client_id = str(uuid.uuid4())[:8]
    
    await manager.connect(websocket, client_id)
    await ensure_realtime_sync_watcher()
    await ensure_tdx_news_sync_watcher()
    
    try:
        # 发送连接成功消息
        await websocket.send_json({
            "type": "connected",
            "data": {
                "client_id": client_id,
                "message": "连接成功"
            },
            "timestamp": datetime.now().isoformat()
        })
        await send_realtime_limit_up_snapshot(client_id)
        
        # 心跳任务
        async def heartbeat():
            while True:
                try:
                    await asyncio.sleep(30)
                    await websocket.send_json({
                        "type": "ping",
                        "timestamp": datetime.now().isoformat()
                    })
                except:
                    break
        
        # 启动心跳
        heartbeat_task = asyncio.create_task(heartbeat())
        
        try:
            while True:
                # 接收客户端消息
                data = await websocket.receive_text()
                message = json.loads(data)
                
                # 处理客户端消息
                await handle_client_message(client_id, message)
        finally:
            heartbeat_task.cancel()
    
    except WebSocketDisconnect:
        logger.info(f"Client {client_id} disconnected")
    except Exception as e:
        logger.error(f"WebSocket error for {client_id}: {e}")
    finally:
        await manager.disconnect(client_id)
        await stop_realtime_sync_watcher_if_idle()
        await stop_tdx_news_sync_watcher_if_idle()


async def handle_client_message(client_id: str, message: dict):
    """处理客户端消息"""
    msg_type = message.get("type")
    data = message.get("data", {})
    
    if msg_type == "pong":
        # 心跳响应
        pass
    
    elif msg_type == "subscribe_stocks":
        # 订阅股票
        stocks = data.get("stocks", [])
        await manager.subscribe_stock(client_id, stocks)
        logger.debug(f"Client {client_id} subscribed to stocks: {stocks}")
    
    elif msg_type == "unsubscribe_stocks":
        # 取消订阅股票
        stocks = data.get("stocks", [])
        await manager.unsubscribe_stock(client_id, stocks)
    
    elif msg_type == "subscribe_types":
        # 订阅消息类型
        types = data.get("types", [])
        await manager.subscribe_message_type(client_id, types)
    
    elif msg_type == "unsubscribe_types":
        # 取消订阅消息类型
        types = data.get("types", [])
        await manager.unsubscribe_message_type(client_id, types)


async def ensure_realtime_sync_watcher():
    """确保实时涨停同步 watcher 已启动"""
    global realtime_sync_task

    if realtime_sync_task and not realtime_sync_task.done():
        return

    realtime_sync_task = asyncio.create_task(realtime_sync_loop())
    logger.info("Realtime sync watcher started")


async def stop_realtime_sync_watcher_if_idle():
    """没有连接时停止 watcher，避免空转"""
    global realtime_sync_task

    if manager.connection_count > 0:
        return

    if realtime_sync_task and not realtime_sync_task.done():
        realtime_sync_task.cancel()
        try:
            await realtime_sync_task
        except asyncio.CancelledError:
            pass
        logger.info("Realtime sync watcher stopped")
    realtime_sync_task = None


async def ensure_tdx_news_sync_watcher():
    """确保聚合快讯 watcher 已启动，提供低延迟 tdx_news_event 推送。"""
    global tdx_news_sync_task

    if tdx_news_sync_task and not tdx_news_sync_task.done():
        return

    tdx_news_realtime_tracker.reset()
    tdx_news_sync_task = asyncio.create_task(tdx_news_sync_loop())
    logger.info("TDX news sync watcher started")


async def stop_tdx_news_sync_watcher_if_idle():
    """没有连接时停止聚合快讯 watcher，避免持续请求外部源。"""
    global tdx_news_sync_task

    if manager.connection_count > 0:
        return

    if tdx_news_sync_task and not tdx_news_sync_task.done():
        tdx_news_sync_task.cancel()
        try:
            await tdx_news_sync_task
        except asyncio.CancelledError:
            pass
        logger.info("TDX news sync watcher stopped")
    tdx_news_sync_task = None


async def send_realtime_limit_up_snapshot(client_id: str):
    """向新连接客户端发送当前实时涨停列表快照"""
    trade_date = today_cn()
    if not await is_a_share_trading_day(trade_date):
        return
    snapshot = realtime_stream_tracker.get_cached_snapshot(trade_date)
    if not is_trading_time():
        if not snapshot or not snapshot.get("data", {}).get("items"):
            return

    if snapshot is None:
        realtime_data = await realtime_limit_up_service.get_realtime_limit_up_list(
            trade_date, include_monitor_context=True
        )
        snapshot = realtime_stream_tracker.sync(realtime_data, trade_date)
        if snapshot is None:
            snapshot = realtime_stream_tracker.get_cached_snapshot(trade_date)

    if snapshot:
        await manager.send_personal_message(
            {
                **snapshot,
                "timestamp": datetime.now().isoformat(),
            },
            client_id,
        )


async def process_realtime_hot_limit_up_tick(trade_date: date) -> int:
    """Fast path: detect new limit-up records and broadcast speech events."""
    realtime_data = await asyncio.wait_for(
        realtime_limit_up_service.get_fast_limit_up_pool(
            trade_date,
            wait_for_refresh=False,
            max_cache_age=REALTIME_HOT_POOL_MAX_CACHE_AGE,
        ),
        timeout=REALTIME_HOT_FETCH_TIMEOUT,
    )
    alerts = realtime_alert_tracker.collect_new_alerts(realtime_data, trade_date)

    for alert in alerts:
        await manager.broadcast_limit_up_alert(
            alert["stock_code"],
            alert["stock_name"],
            alert["time"],
            alert.get("reason"),
            alert.get("continuous_days", 1),
        )
        await broadcast_tdx_limit_up_event(alert, trade_date=trade_date)
        schedule_tdx_stock_move_cache_refresh(alert, trade_date)

    return len(alerts)


def schedule_tdx_stock_move_cache_refresh(alert: dict, trade_date: date) -> None:
    """Refresh stock movement analysis cache for a new limit-up event."""
    stock_code = str(alert.get("stock_code") or "")
    if not stock_code:
        return

    task = asyncio.create_task(refresh_tdx_stock_move_cache(stock_code, trade_date))
    tdx_stock_move_cache_tasks.add(task)

    def consume_result(done_task: asyncio.Task):
        tdx_stock_move_cache_tasks.discard(done_task)
        _consume_background_task_result(done_task, "TDX stock move cache refresh")

    task.add_done_callback(consume_result)


async def refresh_tdx_stock_move_cache(stock_code: str, trade_date: date) -> None:
    async with async_session_maker() as db:
        await tdx_plugin_service.refresh_stock_move_cache(
            stock_code,
            trade_date,
            db=db,
            source_scope="mixed",
        )
        await tdx_plugin_service.refresh_stock_move_cache(
            stock_code,
            trade_date,
            db=db,
            source_scope="ths",
        )


async def process_realtime_rich_limit_up_sync(trade_date: date):
    """Slow path: refresh complete list data for table fields and deltas."""
    if not await is_a_share_trading_day(trade_date):
        return
    realtime_data = await realtime_limit_up_service.get_realtime_limit_up_list(
        trade_date,
        wait_for_pool_refresh=False,
        pool_max_cache_age=REALTIME_RICH_POOL_MAX_CACHE_AGE,
        include_monitor_context=True,
    )
    sync_message = realtime_stream_tracker.sync(realtime_data, trade_date)
    if sync_message:
        await broadcast_realtime_sync_message(sync_message)


def _consume_background_task_result(task: asyncio.Task, task_name: str):
    try:
        task.result()
    except asyncio.CancelledError:
        pass
    except Exception as exc:
        logger.error(f"{task_name} error: {exc}")


async def realtime_sync_loop():
    """基于实时涨停池的列表同步与新增涨停播报循环"""
    rich_sync_task: Optional[asyncio.Task] = None
    last_rich_sync_at = 0.0

    while True:
        try:
            if manager.connection_count == 0:
                await asyncio.sleep(1)
                continue

            if not is_trading_time():
                await asyncio.sleep(REALTIME_SYNC_IDLE_INTERVAL)
                continue

            trade_date = today_cn()
            if not await is_a_share_trading_day(trade_date):
                await asyncio.sleep(REALTIME_SYNC_IDLE_INTERVAL)
                continue
            await process_realtime_hot_limit_up_tick(trade_date)

            now = asyncio.get_running_loop().time()
            rich_due = now - last_rich_sync_at >= REALTIME_RICH_SYNC_INTERVAL
            rich_done = rich_sync_task is None or rich_sync_task.done()
            if rich_due and rich_done:
                last_rich_sync_at = now
                rich_sync_task = asyncio.create_task(
                    process_realtime_rich_limit_up_sync(trade_date)
                )
                rich_sync_task.add_done_callback(
                    lambda task: _consume_background_task_result(task, "Realtime rich sync")
                )

            await asyncio.sleep(REALTIME_HOT_SYNC_INTERVAL)
        except asyncio.CancelledError:
            if rich_sync_task and not rich_sync_task.done():
                rich_sync_task.cancel()
                try:
                    await rich_sync_task
                except asyncio.CancelledError:
                    pass
            raise
        except asyncio.TimeoutError:
            logger.warning("Realtime hot limit-up tick timed out")
            await asyncio.sleep(REALTIME_HOT_SYNC_INTERVAL)
        except Exception as e:
            logger.error(f"Realtime sync watcher error: {e}")
            await asyncio.sleep(REALTIME_HOT_SYNC_INTERVAL)


async def tdx_news_sync_loop():
    """轮询公开快讯源并用 WebSocket 低延迟广播新增聚合快讯。"""
    while True:
        try:
            if manager.connection_count == 0:
                await asyncio.sleep(1)
                continue

            items, _source_status, _warnings = await public_market_news_provider.get_latest_news(
                limit=TDX_NEWS_SYNC_LIMIT,
                force_refresh=True,
            )
            new_items = tdx_news_realtime_tracker.collect_new_items(items)
            if new_items:
                publish_items = new_items[:TDX_NEWS_BROADCAST_LIMIT]
                await warm_tdx_news_speech_cache(publish_items[:TDX_NEWS_TTS_WARM_LIMIT])
                for item in publish_items:
                    await broadcast_tdx_news_event(item)

            await asyncio.sleep(TDX_NEWS_SYNC_INTERVAL)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"TDX news sync watcher error: {e}")
            await asyncio.sleep(TDX_NEWS_SYNC_INTERVAL)


async def broadcast_realtime_sync_message(message: dict):
    """广播实时涨停列表快照或增量更新"""
    msg_type = message.get("type")
    payload = message.get("data", {})

    if msg_type == "limit_up_snapshot":
        await manager.broadcast_limit_up_snapshot(payload)
        return

    if msg_type == "limit_up_delta":
        await manager.broadcast_limit_up_delta(payload)


async def broadcast_tdx_limit_up_event(alert: dict, trade_date: Optional[date] = None):
    """广播通达信插件涨停事件。"""
    stock_code = alert.get("stock_code", "")
    stock_name = alert.get("stock_name", "")
    event_time = alert.get("time", "")
    fallback_reason = alert.get("reason")
    event_trade_date = coerce_tdx_alert_trade_date(trade_date or alert.get("trade_date"))
    reason = await resolve_tdx_limit_up_speech_reason(stock_code, fallback_reason, event_trade_date)
    continuous_days = alert.get("continuous_days")
    status_label = alert.get("board_label") or tdx_limit_up_status_label(continuous_days)
    event_id = f"tdx-limit-up-touch-{stock_code}-{event_time}"
    await manager.broadcast_tdx_plugin_event(
        "tdx_limit_up_event",
        {
            "event_id": event_id,
            "event_type": "limit_up_touched",
            "event_label": "摸板",
            "event_time": event_time,
            "stock_code": stock_code,
            "stock_name": stock_name,
            "board": continuous_days,
            "reason": reason,
            "target_status_label": status_label,
            "speech_text": tdx_limit_up_speech_text(stock_name, status_label, reason),
        },
        stock_code=stock_code,
    )


async def resolve_tdx_limit_up_speech_reason(
    stock_code: str,
    fallback_reason: object = None,
    trade_date: Optional[date] = None,
) -> object:
    if not stock_code:
        return fallback_reason
    try:
        async with async_session_maker() as db:
            cached_reason = await tdx_plugin_service.get_cached_stock_move_reason(
                stock_code,
                trade_date,
                source_scope="mixed",
                db=db,
            )
            if cached_reason:
                return cached_reason
            target_date = trade_date or date.today()
            refreshed_payload = await asyncio.wait_for(
                tdx_plugin_service.refresh_stock_move_cache(
                    stock_code,
                    target_date,
                    db=db,
                    source_scope="mixed",
                ),
                timeout=TDX_LIMIT_UP_REASON_REFRESH_TIMEOUT,
            )
            refreshed_reason = tdx_plugin_service._stock_move_payload_reason_title(refreshed_payload)
            if refreshed_reason:
                return refreshed_reason
    except asyncio.TimeoutError:
        logger.debug(f"TDX limit-up speech reason refresh timed out for {stock_code}")
    except Exception as exc:
        logger.debug(f"TDX limit-up speech reason refresh skipped for {stock_code}: {exc}")
    return fallback_reason


def coerce_tdx_alert_trade_date(value: object) -> Optional[date]:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value or "").strip()
    if not text:
        return None
    with contextlib.suppress(ValueError):
        return date.fromisoformat(text[:10])
    return None


def tdx_limit_up_speech_text(stock_name: str, status_label: str, reason: object = None) -> str:
    reason_text = short_tdx_limit_up_reason(reason)
    return f"{stock_name}{status_label}{f'，{reason_text}' if reason_text else ''}"


def short_tdx_limit_up_reason(reason: object) -> str:
    text = " ".join(str(reason or "").split()).strip()
    if not text or "暂无" in text:
        return ""
    for old in ("其他",):
        text = text.replace(old, "")
    for separator in ("，", ",", "；", ";"):
        text = text.split(separator)[0]
    for separator in ("+", "、", "/"):
        text = text.replace(separator, "加")
    while "加加" in text:
        text = text.replace("加加", "加")
    return text.strip("加")[:24]


def tdx_limit_up_status_label(continuous_days: object) -> str:
    try:
        board = int(continuous_days or 0)
    except (TypeError, ValueError):
        board = 0
    if board <= 0:
        return "涨停"
    return f"{board}板" if board > 1 else "首板"


def tdx_news_speech_text(item: dict) -> str:
    source = str(item.get("source") or "").strip()
    title = " ".join(str(item.get("title") or "").split()).strip()
    if source == "韭研公社":
        return f"{source}新帖，{title}".strip("，")[:120]
    return title[:120]


async def warm_tdx_news_speech_cache(items: list[dict]):
    """提前生成新增快讯的 TTS 缓存，避免前端收到事件后再等待首次合成。"""
    tasks = []
    for item in items:
        text = tdx_news_speech_text(item)
        if not text:
            continue
        tasks.append(asyncio.wait_for(edge_tts_service.synthesize_to_file(text), timeout=TDX_NEWS_TTS_WARM_TIMEOUT))
    if not tasks:
        return
    await asyncio.gather(*tasks, return_exceptions=True)


async def broadcast_tdx_news_event(item: dict):
    """广播通达信插件聚合快讯事件。"""
    payload = dict(item)
    payload["speech_text"] = tdx_news_speech_text(payload)
    await manager.broadcast_tdx_plugin_event(
        "tdx_news_event",
        payload,
        stock_code=None,
    )


def is_trading_time() -> bool:
    """判断是否在交易时间"""
    now = now_cn()
    if now.weekday() >= 5:
        return False
    current_time = now.time()
    
    morning_start = time_type(9, 30)
    morning_end = time_type(11, 30)
    afternoon_start = time_type(13, 0)
    afternoon_end = time_type(15, 0)
    
    return (morning_start <= current_time <= morning_end) or \
           (afternoon_start <= current_time <= afternoon_end)

async def fetch_continuous_data():
    """获取实时连板梯队数据，统一使用实时涨停池口径。"""
    try:
        realtime_items = await realtime_limit_up_service.get_realtime_limit_up_list(date.today())
        return continuous_ladder_service.build_realtime_ladder(realtime_items, min_days=2)
    except Exception as e:
        logger.error(f"获取连板数据失败: {e}")
        return []


@router.websocket("/ws/continuous")
async def continuous_websocket(
    websocket: WebSocket,
    client_id: Optional[str] = Query(None)
):
    """连板数据实时推送WebSocket"""
    if not client_id:
        client_id = str(uuid.uuid4())[:8]
    
    await websocket.accept()
    logger.info(f"Continuous WS connected: {client_id}")
    
    try:
        # 发送初始数据
        data = await fetch_continuous_data()
        logger.info(f"Continuous WS 初始数据: {len(data)} 个梯队")
        await websocket.send_json({
            "type": "continuous_ladder",
            "data": data,
            "timestamp": datetime.now().isoformat()
        })
        
        # 定时推送数据
        while True:
            await asyncio.sleep(1)  # 1秒推送一次
            
            # 交易时间内每秒推送，非交易时间每30秒推送一次
            if is_trading_time():
                data = await fetch_continuous_data()
                await websocket.send_json({
                    "type": "continuous_ladder",
                    "data": data,
                    "timestamp": datetime.now().isoformat()
                })
            else:
                # 非交易时间，每30秒推送一次
                await asyncio.sleep(29)  # 加上前面的1秒共等30秒
                data = await fetch_continuous_data()
                await websocket.send_json({
                    "type": "continuous_ladder",
                    "data": data,
                    "timestamp": datetime.now().isoformat()
                })
    
    except WebSocketDisconnect:
        logger.info(f"Continuous WS disconnected: {client_id}")
    except Exception as e:
        logger.error(f"Continuous WS error: {e}")


# ------------------------------------------------------------------
# 集合竞价异动 1 秒级实时 WebSocket 推送引擎（共享单泵扇出）
# ------------------------------------------------------------------
_auction_ws_clients: dict[str, dict] = {}
_auction_ws_pump_task: Optional[asyncio.Task] = None


async def _send_auction_snapshot_to(client_id: str) -> None:
    from app.services.auction_monitor_service import auction_monitor_service

    client = _auction_ws_clients.get(client_id)
    if not client:
        return
    ws: WebSocket = client["ws"]
    sub = client["sub"]
    try:
        payload = await auction_monitor_service.build_ws_push_payload(
            tab=sub.get("tab", "limit_up_bid"),
            market=sub.get("market", "a_share"),
            exclude_st=bool(sub.get("exclude_st", True)),
            trade_date=sub.get("trade_date") or None,
        )
        await ws.send_json({
            "type": "auction_snapshot",
            "data": payload,
            "timestamp": datetime.now().isoformat(),
        })
    except Exception:
        _auction_ws_clients.pop(client_id, None)


async def _auction_ws_pump_loop() -> None:
    from app.services.auction_monitor_service import auction_monitor_service

    logger.info("AuctionMonitor 1s real-time WS pump started")
    try:
        while _auction_ws_clients:
            cn = now_cn()
            is_weekday = cn.weekday() < 5
            in_live_auction = is_weekday and cn.hour == 9 and (14 <= cn.minute <= 25)
            in_trading = is_weekday and (
                (cn.hour == 9 and cn.minute >= 25)
                or (10 <= cn.hour < 15)
                or (cn.hour == 15 and cn.minute <= 2)
            )
            if in_live_auction or in_trading:
                try:
                    await auction_monitor_service.refresh_live_quotes_fast(today_cn().isoformat())
                except Exception as exc:
                    logger.debug("Auction fast quote pump tick skipped: {}", exc)

                client_ids = list(_auction_ws_clients.keys())
                if client_ids:
                    await asyncio.gather(
                        *[_send_auction_snapshot_to(cid) for cid in client_ids],
                        return_exceptions=True,
                    )
                await asyncio.sleep(1.0 if in_live_auction else 1.5)
            else:
                await asyncio.sleep(10.0)
    except asyncio.CancelledError:
        pass
    finally:
        logger.info("AuctionMonitor real-time WS pump stopped")


def _ensure_auction_ws_pump() -> None:
    global _auction_ws_pump_task
    if _auction_ws_pump_task is None or _auction_ws_pump_task.done():
        _auction_ws_pump_task = asyncio.create_task(_auction_ws_pump_loop())


@router.websocket("/ws/auction-monitor")
async def auction_monitor_websocket(
    websocket: WebSocket,
    client_id: Optional[str] = Query(None),
):
    """集合竞价异动 1 秒级实时推送 WebSocket（09:15-09:25 1秒推，盘中 1.5秒推）"""
    cid = client_id or f"auc-{str(uuid.uuid4())[:8]}"
    await websocket.accept()
    _auction_ws_clients[cid] = {
        "ws": websocket,
        "sub": {
            "tab": "limit_up_bid",
            "market": "a_share",
            "exclude_st": True,
            "trade_date": None,
        },
    }
    _ensure_auction_ws_pump()
    logger.info("AuctionMonitor WS connected: {}", cid)

    try:
        # Send immediate initial snapshot on connect
        await _send_auction_snapshot_to(cid)
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            mtype = msg.get("type")
            if mtype == "subscribe":
                sub = _auction_ws_clients.get(cid, {}).get("sub")
                if sub is not None:
                    if "tab" in msg:
                        sub["tab"] = str(msg["tab"] or "limit_up_bid")
                    if "market" in msg:
                        sub["market"] = str(msg["market"] or "a_share")
                    if "exclude_st" in msg:
                        sub["exclude_st"] = bool(msg["exclude_st"])
                    if "trade_date" in msg:
                        sub["trade_date"] = msg["trade_date"] or None
                await _send_auction_snapshot_to(cid)
            elif mtype == "ping":
                await websocket.send_json({"type": "pong", "timestamp": datetime.now().isoformat()})
    except WebSocketDisconnect:
        logger.info("AuctionMonitor WS disconnected: {}", cid)
    except Exception as exc:
        logger.debug("AuctionMonitor WS closed ({}): {}", cid, exc)
    finally:
        _auction_ws_clients.pop(cid, None)
        if not _auction_ws_clients and _auction_ws_pump_task and not _auction_ws_pump_task.done():
            _auction_ws_pump_task.cancel()
