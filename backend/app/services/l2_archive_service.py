"""
盘中 L2 时间机器自动归档与回放服务：
- 09:24:15 集合竞价定格（竞价强股前8）
- 涨停首封 / 炸板 / 回封实时事件触发抓拍（非阻塞队列 + 90秒冷却防抖）
- 盘中自选观察池定时巡检切片（09:35 / 10:00 / 10:30 / 11:25 / 13:15 / 14:30 / 14:57）
- 手动归档定格 & 保留最近 10 个交易日自动清理
"""
import asyncio
import json
import re
import shutil
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import unquote

from loguru import logger

from app.core.event_bus import Event, EventType, event_bus
from app.services.l2_agent_service import L2AgentError, STOCK_CODE_RE, l2_agent_service
from app.utils.time_utils import today_cn

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SAFE_FILENAME_RE = re.compile(r"^[A-Za-z0-9_\-]+\.png$")

TRIGGER_LABELS = {
    "auction_0924": "09:24竞价定格",
    "limit_up_first": "首次涨停定格",
    "limit_up_open": "炸板瞬间定格",
    "limit_up_reseal": "回封瞬间定格",
    "scheduled_slice": "盘中定时切片",
    "panorama": "四维全景归档",
    "manual": "手动定格",
}


class L2ArchiveService:
    def __init__(self, root_dir: Optional[Path] = None) -> None:
        self._root = root_dir or Path("./data/l2_archive")
        self._queue: asyncio.Queue[tuple[str, str, str]] = asyncio.Queue(maxsize=40)
        self._worker_task: Optional[asyncio.Task] = None
        self._cooldowns: Dict[tuple[str, str], float] = {}
        self._cooldown_seconds = 90.0
        self._subscribed = False

    @property
    def root_dir(self) -> Path:
        self._root.mkdir(parents=True, exist_ok=True)
        return self._root

    def _stock_dir(self, stock_code: str, trade_date: str) -> Path:
        d = self.root_dir / trade_date / stock_code
        d.mkdir(parents=True, exist_ok=True)
        return d

    def _index_path(self, stock_code: str, trade_date: str) -> Path:
        return self._stock_dir(stock_code, trade_date) / "index.json"

    def _read_index(self, stock_code: str, trade_date: str) -> List[Dict[str, Any]]:
        idx_path = self.root_dir / trade_date / stock_code / "index.json"
        if not idx_path.exists():
            return []
        try:
            data = json.loads(idx_path.read_text(encoding="utf-8"))
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def _write_index(self, stock_code: str, trade_date: str, items: List[Dict[str, Any]]) -> None:
        idx_path = self._index_path(stock_code, trade_date)
        idx_path.write_text(
            json.dumps(items, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    def _resolve_date(self, trade_date: Optional[str]) -> str:
        if trade_date and DATE_RE.fullmatch(trade_date):
            return trade_date
        return today_cn().isoformat()

    async def capture_and_archive(
        self,
        stock_code: str,
        *,
        trigger_type: str = "manual",
        trigger_label: Optional[str] = None,
        trade_date: Optional[str] = None,
        force: bool = True,
    ) -> Dict[str, Any]:
        if not STOCK_CODE_RE.fullmatch(stock_code):
            raise L2AgentError("股票代码必须为 6 位数字", status_code=400)
        if not l2_agent_service.is_configured():
            raise L2AgentError("L2 视觉节点未配置或未启用", status_code=503)

        png_bytes, headers = await l2_agent_service.capture_snapshot_png(
            stock_code, region="full", force=force, wait_ms=1600
        )
        return self.save_png_bytes(
            stock_code,
            png_bytes,
            trigger_type=trigger_type,
            trigger_label=trigger_label,
            trade_date=trade_date,
            window_title=unquote(headers.get("X-L2-Window-Title", "")),
            latency_ms=int(headers.get("X-L2-Latency-Ms") or 0),
        )

    def save_png_bytes(
        self,
        stock_code: str,
        png_bytes: bytes,
        *,
        trigger_type: str = "manual",
        trigger_label: Optional[str] = None,
        trade_date: Optional[str] = None,
        window_title: str = "",
        latency_ms: int = 0,
    ) -> Dict[str, Any]:
        tdate = self._resolve_date(trade_date)
        now_dt = datetime.now()
        hhmmss = now_dt.strftime("%H%M%S")
        safe_type = re.sub(r"[^a-zA-Z0-9_]", "_", trigger_type)[:24] or "manual"
        filename = f"{hhmmss}_{safe_type}.png"
        target_dir = self._stock_dir(stock_code, tdate)
        img_path = target_dir / filename
        img_path.write_bytes(png_bytes)

        label = (trigger_label or TRIGGER_LABELS.get(trigger_type) or trigger_type).strip()[:32]
        entry = {
            "id": f"{tdate}_{hhmmss}_{safe_type}",
            "stock_code": stock_code,
            "trade_date": tdate,
            "captured_at": now_dt.strftime("%H:%M:%S"),
            "captured_full": now_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "trigger_type": trigger_type,
            "trigger_label": label,
            "window_title": window_title,
            "latency_ms": latency_ms,
            "filename": filename,
            "size_bytes": len(png_bytes),
            "image_url": f"/api/v1/l2-agent/timeline/{stock_code}/image/{filename}?trade_date={tdate}",
        }
        items = self._read_index(stock_code, tdate)
        items = [it for it in items if it.get("filename") != filename]
        items.append(entry)
        # 每日单股最多保留 30 张防磁盘膨胀
        if len(items) > 30:
            dropped = items[:-30]
            items = items[-30:]
            for old in dropped:
                old_file = target_dir / str(old.get("filename") or "")
                if old_file.exists():
                    try:
                        old_file.unlink()
                    except OSError:
                        pass
        self._write_index(stock_code, tdate, items)
        return entry

    def list_available_dates(self, stock_code: str) -> List[str]:
        if not self.root_dir.exists():
            return []
        dates: List[str] = []
        for child in self.root_dir.iterdir():
            if child.is_dir() and DATE_RE.fullmatch(child.name):
                if (child / stock_code / "index.json").exists():
                    dates.append(child.name)
        dates.sort(reverse=True)
        return dates

    def list_timeline(
        self,
        stock_code: str,
        *,
        trade_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        if not STOCK_CODE_RE.fullmatch(stock_code):
            raise L2AgentError("股票代码必须为 6 位数字", status_code=400)
        available_dates = self.list_available_dates(stock_code)
        if trade_date and DATE_RE.fullmatch(trade_date):
            selected_date = trade_date
        elif available_dates:
            selected_date = available_dates[0]
        else:
            selected_date = today_cn().isoformat()

        items = self._read_index(stock_code, selected_date)
        return {
            "stock_code": stock_code,
            "trade_date": selected_date,
            "available_dates": available_dates,
            "count": len(items),
            "items": items,
        }

    def get_archive_image_path(
        self,
        stock_code: str,
        filename: str,
        *,
        trade_date: Optional[str] = None,
    ) -> Path:
        if not STOCK_CODE_RE.fullmatch(stock_code):
            raise L2AgentError("股票代码必须为 6 位数字", status_code=400)
        if not SAFE_FILENAME_RE.fullmatch(filename):
            raise L2AgentError("非法文件名", status_code=400)
        tdate = self._resolve_date(trade_date)
        path = (self.root_dir / tdate / stock_code / filename).resolve()
        if not str(path).startswith(str(self.root_dir.resolve())) or not path.exists():
            raise L2AgentError("未找到对应的归档快照", status_code=404)
        return path

    async def archive_batch(
        self,
        stock_codes: List[str],
        *,
        trigger_type: str,
        trigger_label: Optional[str] = None,
        max_count: int = 10,
    ) -> Dict[str, Any]:
        if not l2_agent_service.is_configured():
            return {"skipped": True, "reason": "l2_agent_disabled", "saved": 0}
        status = await l2_agent_service.get_status()
        if not status.get("online"):
            return {"skipped": True, "reason": "l2_agent_offline", "saved": 0}

        seen = set()
        targets: List[str] = []
        for c in stock_codes:
            code = str(c or "").strip()[:6]
            if STOCK_CODE_RE.fullmatch(code) and code not in seen:
                seen.add(code)
                targets.append(code)
            if len(targets) >= max_count:
                break

        saved = 0
        errors = 0
        for code in targets:
            try:
                await self.capture_and_archive(
                    code,
                    trigger_type=trigger_type,
                    trigger_label=trigger_label,
                    force=True,
                )
                saved += 1
            except Exception as exc:
                errors += 1
                logger.warning(f"L2 archive batch failed for {code} ({trigger_type}): {exc}")
        logger.info(f"L2 archive batch [{trigger_type}]: saved={saved}/{len(targets)}, errors={errors}")
        return {"skipped": False, "saved": saved, "errors": errors, "targets": targets}

    def cleanup_old_archives(self, keep_days: int = 10) -> int:
        if not self.root_dir.exists():
            return 0
        date_dirs = sorted(
            [d for d in self.root_dir.iterdir() if d.is_dir() and DATE_RE.fullmatch(d.name)],
            key=lambda p: p.name,
            reverse=True,
        )
        removed = 0
        for old_dir in date_dirs[keep_days:]:
            try:
                shutil.rmtree(old_dir)
                removed += 1
            except OSError as exc:
                logger.warning(f"Failed removing old L2 archive dir {old_dir}: {exc}")
        return removed

    def enqueue_event_capture(
        self,
        stock_code: str,
        trigger_type: str,
        trigger_label: Optional[str] = None,
    ) -> bool:
        if not l2_agent_service.is_configured():
            return False
        if not STOCK_CODE_RE.fullmatch(stock_code):
            return False
        now = time.time()
        key = (stock_code, trigger_type)
        if now - self._cooldowns.get(key, 0.0) < self._cooldown_seconds:
            return False
        self._cooldowns[key] = now
        try:
            self._queue.put_nowait((stock_code, trigger_type, trigger_label or TRIGGER_LABELS.get(trigger_type, trigger_type)))
            return True
        except asyncio.QueueFull:
            return False

    async def _on_event(self, event: Event) -> None:
        data = event.data or {}
        code = str(data.get("stock_code") or "").strip()[:6]
        if not STOCK_CODE_RE.fullmatch(code):
            return
        mapping = {
            EventType.LIMIT_UP: ("limit_up_first", "首次涨停定格"),
            EventType.LIMIT_UP_OPEN: ("limit_up_open", "炸板瞬间定格"),
            EventType.LIMIT_UP_RESEAL: ("limit_up_reseal", "回封瞬间定格"),
        }
        if event.type in mapping:
            ttype, tlabel = mapping[event.type]
            self.enqueue_event_capture(code, ttype, tlabel)

    async def _worker_loop(self) -> None:
        while True:
            try:
                code, ttype, tlabel = await self._queue.get()
                try:
                    await self.capture_and_archive(
                        code,
                        trigger_type=ttype,
                        trigger_label=tlabel,
                        force=True,
                    )
                except Exception as exc:
                    logger.debug(f"L2 event archive skipped for {code} ({ttype}): {exc}")
                finally:
                    self._queue.task_done()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning(f"L2 archive worker loop error: {exc}")

    async def start(self) -> None:
        if not self._subscribed:
            event_bus.subscribe(EventType.LIMIT_UP, self._on_event)
            event_bus.subscribe(EventType.LIMIT_UP_OPEN, self._on_event)
            event_bus.subscribe(EventType.LIMIT_UP_RESEAL, self._on_event)
            self._subscribed = True
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(self._worker_loop())
            logger.info("L2ArchiveService event worker started")

    async def stop(self) -> None:
        if self._worker_task and not self._worker_task.done():
            self._worker_task.cancel()
            try:
                await self._worker_task
            except asyncio.CancelledError:
                pass
        self._worker_task = None


l2_archive_service = L2ArchiveService()
