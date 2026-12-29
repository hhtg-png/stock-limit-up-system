"""Dedicated Call-Auction Monitor service with unified cached daily universe & accurate 10-tab screening."""
from __future__ import annotations

import asyncio
import time
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.data_collectors.tencent_api import tencent_api
from app.database import async_session_maker
from app.models.auction_snapshot import AuctionCheckpointSnapshot
from app.models.hithink_archive import HiThinkDailyArchive
from app.models.market_review import MarketReviewStockDaily
from app.models.stock import Stock
from app.models.watchlist import WatchlistItem
from app.services.hithink_finance_service import (
    HiThinkFinanceError,
    from_thscode,
    hithink_finance_service,
)
from app.utils.time_utils import CN_TZ, today_cn

AUCTION_WARN_LABELS: Dict[str, str] = {
    "68710": "涨停试盘",
    "68711": "跌停试盘",
    "68712": "涨停撤单",
    "68713": "竞价抢筹",
    "68714": "竞价砸盘",
    "68715": "大幅高开",
    "68716": "大幅低开",
    "68717": "急速上涨",
    "68718": "急速下跌",
}


def _limit_threshold_pct(code: str, name: Optional[str] = None) -> float:
    if name and _is_st_name(name):
        return 4.7
    six = from_thscode(code)
    if six.startswith(("30", "68")):
        return 19.5
    if six.startswith(("4", "8", "92")):
        return 29.0
    return 9.5


def _is_st_name(name: Optional[str]) -> bool:
    up = str(name or "").upper()
    return "ST" in up or "退" in up


def _matches_market(code: str, market: str) -> bool:
    six = from_thscode(code)
    if market == "sh_sz_main":
        return six.startswith(("60", "00"))
    if market == "gem":
        return six.startswith("30")
    if market == "star":
        return six.startswith("68")
    return True


def _estimate_seal_yuan(
    auction_price: Optional[float],
    auction_unmatched: Optional[float],
    auction_amount: Optional[float],
) -> float:
    """Estimate unmatched bid/ask value in yuan (fallback to auction_amount only when unmatched is 0)."""
    price = float(auction_price or 0)
    unmatched = abs(float(auction_unmatched or 0))
    if price > 0 and unmatched > 0:
        val = unmatched * price * 100.0
        # Guard only against impossible > 5000亿 share-vs-hand mismatch
        if val > 5e11:
            val = unmatched * price
        return round(val, 2)
    return round(float(auction_amount or 0), 2)


def _unmatched_seal_only(
    auction_price: Optional[float],
    auction_unmatched: Optional[float],
) -> Optional[float]:
    """Compute true unmatched bid/ask seal value in yuan; returns None when unmatched is 0."""
    price = float(auction_price or 0)
    unmatched = abs(float(auction_unmatched or 0))
    if price > 0 and unmatched > 0:
        val = unmatched * price * 100.0
        if val > 5e11:
            val = unmatched * price
        return round(val, 2)
    return None


def _split_concepts(reason: Optional[str]) -> List[str]:
    if not reason:
        return []
    text = str(reason).replace("；", "+").replace("、", "+").replace(",", "+").replace("/", "+").replace(" ", "+")
    parts = [p.strip() for p in text.split("+") if p.strip() and len(p.strip()) <= 14]
    seen = set()
    uniq = []
    for p in parts:
        if p not in seen:
            seen.add(p)
            uniq.append(p)
    return uniq[:2]


def _format_board_label(
    cur_rev: Optional[MarketReviewStockDaily],
    prev_rev: Optional[MarketReviewStockDaily],
    direction: str = "up",
) -> str:
    if direction == "down":
        if cur_rev and cur_rev.change_pct is not None and cur_rev.change_pct <= -9.5:
            return "跌停"
        return ""
    if cur_rev:
        today_days = int(cur_rev.today_continuous_days or 0)
        if today_days >= 2:
            return f"{today_days}板"
        if today_days == 1 or cur_rev.today_sealed_close:
            return "首板"
    if prev_rev:
        prev_days = int(prev_rev.today_continuous_days or 0)
        if prev_days >= 2:
            return f"昨{prev_days}板"
        if prev_days == 1 or prev_rev.today_sealed_close:
            return "昨首板"
        if prev_rev.today_broken:
            return "昨炸板"
    return ""


class AuctionMonitorService:
    """Pre-enriched cached daily auction universe + 4-zone overview + instant 10-tab rankings."""

    def __init__(self) -> None:
        self._universe_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._hist_zone_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._dates_cache: Optional[Tuple[float, List[str]]] = None
        self._tick_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._em_cooldown_until: float = 0.0
        self._em_consecutive_failures: int = 0
        self._universe_lock = asyncio.Lock()
        self._bg_enrich_task: Optional[asyncio.Task] = None
        self._live_tick_history: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
        self._last_universe_refresh_ts: float = 0.0
        self._benchmark_cache: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}

    @staticmethod
    def _is_live_bidding_stage(active_date: str) -> bool:
        """True during weekday 09:14:00-09:25:10 China time for today's date (must use stage='live')."""
        now_cn = datetime.now(CN_TZ)
        if active_date != today_cn().isoformat() or now_cn.weekday() >= 5:
            return False
        return now_cn.hour == 9 and (
            (14 <= now_cn.minute < 25) or (now_cn.minute == 25 and now_cn.second < 10)
        )

    @staticmethod
    def _is_live_auction_window() -> bool:
        now_cn = datetime.now(CN_TZ)
        return now_cn.weekday() < 5 and now_cn.hour == 9 and 14 <= now_cn.minute <= 26

    async def _load_tick_archive_from_db(self, stock_code: str, trade_date: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """Load persisted 09:15-09:25 tick curve from HiThinkDailyArchive if available."""
        try:
            async with async_session_maker() as session:
                stmt = select(HiThinkDailyArchive).where(
                    HiThinkDailyArchive.archive_type == f"auction_ticks_{stock_code}"
                )
                if trade_date:
                    stmt = stmt.where(HiThinkDailyArchive.trade_date == trade_date)
                else:
                    stmt = stmt.order_by(desc(HiThinkDailyArchive.trade_date))
                row = (await session.execute(stmt.limit(1))).scalar_one_or_none()
                if row and isinstance(row.payload_json, dict) and row.payload_json.get("ticks"):
                    return dict(row.payload_json)
        except Exception:
            pass
        return None

    async def _save_tick_archive_to_db(self, stock_code: str, trade_date: str, payload: Dict[str, Any]) -> None:
        """Persist fetched 09:15-09:25 tick curve so future views need 0 external calls."""
        if not payload.get("ticks"):
            return
        try:
            async with async_session_maker() as session:
                stmt = select(HiThinkDailyArchive).where(
                    HiThinkDailyArchive.trade_date == trade_date,
                    HiThinkDailyArchive.archive_type == f"auction_ticks_{stock_code}",
                )
                existing = (await session.execute(stmt)).scalar_one_or_none()
                if existing is None:
                    session.add(
                        HiThinkDailyArchive(
                            trade_date=trade_date,
                            archive_type=f"auction_ticks_{stock_code}",
                            payload_json=payload,
                            updated_at=datetime.now(),
                        )
                    )
                else:
                    existing.payload_json = payload
                    existing.updated_at = datetime.now()
                await session.commit()
        except Exception as exc:
            logger.debug("_save_tick_archive_to_db skipped ({}): {}", stock_code, exc)

    async def _build_ticks_from_checkpoints_db(
        self,
        stock_code: str,
        trade_date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Fallback: build 09:15 -> 09:20 -> 09:25 evolution from persisted SQLite checkpoints."""
        try:
            async with async_session_maker() as session:
                stmt = select(AuctionCheckpointSnapshot).where(
                    AuctionCheckpointSnapshot.stock_code == stock_code
                )
                if trade_date:
                    stmt = stmt.where(AuctionCheckpointSnapshot.trade_date == trade_date)
                else:
                    stmt = stmt.order_by(desc(AuctionCheckpointSnapshot.trade_date))
                rows = (await session.execute(stmt)).scalars().all()
                if not rows:
                    return None
                target_date = trade_date or max(r.trade_date for r in rows)
                day_rows = {r.checkpoint: r for r in rows if r.trade_date == target_date}
                if not day_rows:
                    return None

                time_map = {"0915": "09:15:54", "0920": "09:20:00", "0925": "09:25:00"}
                ticks: List[Dict[str, Any]] = []
                ckpts: Dict[str, Optional[Dict[str, Any]]] = {"0915": None, "0920": None, "0925": None}
                stock_name = stock_code
                pre_close: Optional[float] = None
                for key in ("0915", "0920", "0925"):
                    r = day_rows.get(key)
                    if not r:
                        continue
                    stock_name = r.stock_name or stock_name
                    px = float(r.auction_price or 0)
                    pct = float(r.auction_pct) if r.auction_pct is not None else None
                    if pre_close is None and px > 0 and pct is not None and (100.0 + pct) > 0:
                        pre_close = round(px / (1.0 + pct / 100.0), 2)
                    amt = float(r.auction_amount or r.seal_amount_yuan or 0)
                    vol_hands = round(amt / (px * 100.0), 1) if px > 0 and amt > 0 else 0.0
                    pt = {
                        "time": time_map[key],
                        "price": px,
                        "pct": round(pct, 2) if pct is not None else None,
                        "volume_hands": vol_hands,
                        "amount_yuan": round(amt, 2),
                    }
                    ticks.append(pt)
                    ckpts[key] = pt

                if not ticks:
                    return None
                now_cn = datetime.now(CN_TZ)
                in_live = now_cn.weekday() < 5 and now_cn.hour == 9 and 14 <= now_cn.minute <= 26
                return {
                    "stock_code": stock_code,
                    "stock_name": stock_name,
                    "trade_date": target_date,
                    "pre_close": pre_close,
                    "source": "checkpoints",
                    "live_auction_window": in_live,
                    "server_time": now_cn.strftime("%H:%M:%S"),
                    "ticks": ticks,
                    "checkpoints": ckpts,
                }
        except Exception as exc:
            logger.debug("_build_ticks_from_checkpoints_db skipped ({}): {}", stock_code, exc)
            return None

    async def fetch_stock_auction_ticks(
        self,
        stock_code: str,
        *,
        trade_date: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Fetch real 09:15:00-09:25:00 call-auction tick curve with SQLite archive + checkpoint fallback."""
        six = from_thscode(stock_code)
        if len(six) != 6:
            return {"stock_code": six, "ticks": [], "checkpoints": {}, "source": "none"}

        now_cn = datetime.now(CN_TZ)
        in_live_auction = now_cn.weekday() < 5 and now_cn.hour == 9 and 14 <= now_cn.minute <= 26
        cache_key = f"{six}:{trade_date or 'latest'}"

        now_ts = time.monotonic()
        if not force and cache_key in self._tick_cache:
            exp, cached = self._tick_cache[cache_key]
            if now_ts < exp:
                return cached

        # 0. Check our own 1-second live-recorded tick ring buffer first!
        target_d = trade_date or today_cn().isoformat()
        live_pts = (self._live_tick_history.get(target_d) or {}).get(six)
        if live_pts and len(live_pts) >= 3:
            def _pick_live(s_t: str, e_t: str, last: bool = True) -> Optional[Dict[str, Any]]:
                ms = [p for p in live_pts if s_t <= p["time"] <= e_t]
                if not ms:
                    return None
                return ms[-1] if last else ms[0]

            c15 = _pick_live("09:15:00", "09:15:59", True) or _pick_live("09:15:00", "09:16:30", False)
            c20 = _pick_live("09:19:50", "09:20:20", False) or _pick_live("09:19:30", "09:20:59", True)
            c25 = _pick_live("09:24:50", "09:25:30", True) or live_pts[-1]
            return {
                "stock_code": six,
                "stock_name": live_pts[-1].get("name") or six,
                "trade_date": target_d,
                "pre_close": live_pts[-1].get("pre_close"),
                "source": "realtime_ticks",
                "live_auction_window": in_live_auction,
                "server_time": now_cn.strftime("%H:%M:%S"),
                "ticks": [
                    {
                        "time": p["time"],
                        "price": p["price"],
                        "pct": p["pct"],
                        "volume_hands": p["volume_hands"],
                        "amount_yuan": p["amount_yuan"],
                    }
                    for p in live_pts
                ],
                "checkpoints": {"0915": c15, "0920": c20, "0925": c25},
            }

        # 1. Check persisted full-tick archive in SQLite first (unless actively live-refreshing)
        if not (force and in_live_auction):
            archived = await self._load_tick_archive_from_db(six, trade_date=trade_date)
            if archived:
                archived["live_auction_window"] = in_live_auction
                archived["server_time"] = now_cn.strftime("%H:%M:%S")
                archived.setdefault("source", "archive")
                self._tick_cache[cache_key] = (now_ts + 1800, archived)
                return archived

        # 2. If requesting a non-latest historical date, resolve directly from SQLite checkpoints
        available_dates = await self._get_available_dates()
        latest_date = available_dates[0] if available_dates else today_cn().isoformat()
        if trade_date and trade_date != latest_date:
            ckpt_res = await self._build_ticks_from_checkpoints_db(six, trade_date=trade_date)
            if ckpt_res:
                return ckpt_res
            return {
                "stock_code": six,
                "trade_date": trade_date,
                "live_auction_window": in_live_auction,
                "server_time": now_cn.strftime("%H:%M:%S"),
                "source": "none",
                "ticks": [],
                "checkpoints": {},
            }

        # 3. Try live Eastmoney details/get (respecting cooldown circuit-breaker)
        payload: Optional[Dict[str, Any]] = None
        if now_ts >= self._em_cooldown_until:
            import json as _json
            import urllib.request

            prefix = "1" if six.startswith(("6", "9")) else "0"
            url = (
                "https://push2.eastmoney.com/api/qt/stock/details/get"
                f"?fields1=f1,f2,f3,f4&fields2=f51,f52,f53,f54,f55&pos=0&secid={prefix}.{six}"
            )

            def _sync_get() -> Dict[str, Any]:
                req = urllib.request.Request(
                    url,
                    headers={
                        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36",
                        "Referer": "https://quote.eastmoney.com/",
                    },
                )
                with urllib.request.urlopen(req, timeout=6) as resp:
                    return _json.loads(resp.read().decode("utf-8"))

            try:
                payload = await asyncio.to_thread(_sync_get)
                self._em_consecutive_failures = 0
            except Exception as exc:
                self._em_consecutive_failures += 1
                if self._em_consecutive_failures >= 3:
                    self._em_cooldown_until = time.monotonic() + 120
                logger.debug("fetch_stock_auction_ticks upstream failed ({}): {}", six, exc)

        if payload:
            data = payload.get("data") or {}
            pre_close = float(data.get("prePrice") or 0)
            stock_name = str(data.get("name") or six)
            raw_details = data.get("details") or []

            ticks: List[Dict[str, Any]] = []
            for entry in raw_details:
                parts = str(entry).split(",")
                if len(parts) < 3:
                    continue
                tm = parts[0]
                if tm > "09:25:59":
                    break
                try:
                    px = float(parts[1])
                    vol_hands = float(parts[2])
                except (TypeError, ValueError):
                    continue
                amt_yuan = round(px * vol_hands * 100.0, 2)
                pct = round(((px - pre_close) / pre_close) * 100.0, 2) if pre_close > 0 else None
                ticks.append({
                    "time": tm,
                    "price": px,
                    "pct": pct,
                    "volume_hands": vol_hands,
                    "amount_yuan": amt_yuan,
                })

            if ticks:
                def _pick_node(start_t: str, end_t: str, prefer_last: bool = True) -> Optional[Dict[str, Any]]:
                    matches = [t for t in ticks if start_t <= t["time"] <= end_t]
                    if not matches:
                        return None
                    return matches[-1] if prefer_last else matches[0]

                t0915 = _pick_node("09:15:00", "09:15:59", prefer_last=True) or _pick_node("09:15:00", "09:16:30", prefer_last=False)
                t0920 = _pick_node("09:19:50", "09:20:20", prefer_last=False) or _pick_node("09:19:30", "09:20:59", prefer_last=True)
                t0925 = _pick_node("09:24:50", "09:25:30", prefer_last=True) or ticks[-1]

                result = {
                    "stock_code": six,
                    "stock_name": stock_name,
                    "trade_date": latest_date,
                    "pre_close": pre_close if pre_close > 0 else None,
                    "source": "realtime_ticks",
                    "live_auction_window": in_live_auction,
                    "server_time": now_cn.strftime("%H:%M:%S"),
                    "ticks": ticks,
                    "checkpoints": {
                        "0915": t0915,
                        "0920": t0920,
                        "0925": t0925,
                    },
                }
                ttl = 5 if in_live_auction else 1800
                self._tick_cache[cache_key] = (time.monotonic() + ttl, result)
                if not in_live_auction:
                    await self._save_tick_archive_to_db(six, latest_date, result)
                return result

        # 4. Bulletproof fallback: synthesize 09:15 -> 09:20 -> 09:25 from SQLite checkpoints
        ckpt_res = await self._build_ticks_from_checkpoints_db(six, trade_date=trade_date or latest_date)
        if ckpt_res:
            self._tick_cache[cache_key] = (time.monotonic() + 60, ckpt_res)
            return ckpt_res

        # 5. Final fallback: single 09:25 node from HiThink auction snapshot if configured
        if hithink_finance_service.is_configured():
            try:
                snaps = await hithink_finance_service.get_auction_snapshots_batch([six], stage="final", force=False)
                snap = snaps.get(six)
                if snap and snap.get("auction_price") is not None:
                    px = float(snap["auction_price"])
                    pct = round(float(snap["auction_pct"]), 2) if snap.get("auction_pct") is not None else None
                    amt = float(snap.get("auction_amount") or 0)
                    pt25 = {
                        "time": "09:25:00",
                        "price": px,
                        "pct": pct,
                        "volume_hands": round(amt / (px * 100.0), 1) if px > 0 and amt > 0 else 0.0,
                        "amount_yuan": round(amt, 2),
                    }
                    pre_close = round(px / (1.0 + pct / 100.0), 2) if (px > 0 and pct is not None and 100 + pct > 0) else None
                    return {
                        "stock_code": six,
                        "stock_name": str(snap.get("name") or six),
                        "trade_date": latest_date,
                        "pre_close": pre_close,
                        "source": "hithink_snapshot",
                        "live_auction_window": in_live_auction,
                        "server_time": now_cn.strftime("%H:%M:%S"),
                        "ticks": [pt25],
                        "checkpoints": {"0915": None, "0920": None, "0925": pt25},
                    }
            except Exception:
                pass

        return {
            "stock_code": six,
            "trade_date": trade_date or latest_date,
            "live_auction_window": in_live_auction,
            "server_time": now_cn.strftime("%H:%M:%S"),
            "source": "none",
            "ticks": [],
            "checkpoints": {},
        }

    async def _enrich_rows_with_live_ticks(
        self,
        rows: List[Dict[str, Any]],
        *,
        limit: int = 12,
        force: bool = False,
    ) -> None:
        """Gently populate missing 09:15 / 09:20 / 09:25 nodes without triggering upstream rate-limits."""
        targets = [r for r in rows[:limit] if r.get("seal_0915") is None or r.get("seal_0920") is None]
        if not targets:
            return
        sem = asyncio.Semaphore(2)

        async def _one(row: Dict[str, Any]):
            async with sem:
                info = await self.fetch_stock_auction_ticks(row["stock_code"], force=False)
                await asyncio.sleep(0.15)
            ckpts = info.get("checkpoints") or {}
            c15 = ckpts.get("0915")
            c20 = ckpts.get("0920")
            c25 = ckpts.get("0925")
            if c15 and row.get("seal_0915") is None:
                row["seal_0915"] = c15.get("amount_yuan")
                row["pct_0915"] = c15.get("pct")
            if c20 and row.get("seal_0920") is None:
                row["seal_0920"] = c20.get("amount_yuan")
                row["pct_0920"] = c20.get("pct")
            if c25 and row.get("seal_0925") is None:
                matched_25 = float(c25.get("amount_yuan") or 0)
                cur_25 = float(row.get("seal_0925") or 0)
                row["seal_0925"] = max(cur_25, matched_25) if cur_25 > 0 else matched_25
                row["pct_0925"] = c25.get("pct")
            s15, s20 = row.get("seal_0915"), row.get("seal_0920")
            row["withdraw_warning"] = bool(s15 and s20 is not None and s15 > 0 and s20 < s15 * 0.5)

        await asyncio.gather(*[_one(r) for r in targets], return_exceptions=True)

    async def _get_available_dates(self, db: Optional[AsyncSession] = None) -> List[str]:
        now_ts = time.monotonic()
        if self._dates_cache and now_ts < self._dates_cache[0]:
            return list(self._dates_cache[1])
        dates_set = set()
        if hithink_finance_service.is_configured():
            for d in await hithink_finance_service.get_auction_opportunity_dates():
                dates_set.add(d)

        try:
            async with async_session_maker() as session:
                stmt = (
                    select(MarketReviewStockDaily.trade_date)
                    .distinct()
                    .order_by(desc(MarketReviewStockDaily.trade_date))
                    .limit(30)
                )
                for d in (await session.execute(stmt)).scalars().all():
                    if isinstance(d, date):
                        dates_set.add(d.isoformat())

                stmt2 = (
                    select(AuctionCheckpointSnapshot.trade_date)
                    .distinct()
                    .order_by(desc(AuctionCheckpointSnapshot.trade_date))
                    .limit(30)
                )
                for d in (await session.execute(stmt2)).scalars().all():
                    if d:
                        dates_set.add(str(d))
        except Exception:
            pass

        sorted_dates = sorted(dates_set, reverse=True)
        self._dates_cache = (time.monotonic() + 300, sorted_dates)
        return list(sorted_dates)

    async def _resolve_active_and_prev_dates(
        self,
        db: Optional[AsyncSession],
        requested_date: Optional[str],
    ) -> Tuple[str, List[str], Optional[str], List[str]]:
        available = await self._get_available_dates(db)
        active = requested_date or (available[0] if available else today_cn().isoformat())
        if active not in available:
            available = sorted({*available, active}, reverse=True)
        idx = available.index(active)
        three_days = available[idx : idx + 3]
        prev_day = available[idx + 1] if idx + 1 < len(available) else None
        return active, three_days, prev_day, available[:30]

    async def _load_review_map(
        self,
        db: Optional[AsyncSession],
        trade_date_str: Optional[str],
    ) -> Dict[str, MarketReviewStockDaily]:
        if not trade_date_str:
            return {}
        try:
            d_obj = date.fromisoformat(trade_date_str)
        except ValueError:
            return {}
        try:
            async with async_session_maker() as session:
                stmt = select(MarketReviewStockDaily).where(MarketReviewStockDaily.trade_date == d_obj)
                rows = (await session.execute(stmt)).scalars().all()
                return {from_thscode(r.stock_code): r for r in rows}
        except Exception as exc:
            logger.debug("_load_review_map skipped ({}): {}", trade_date_str, exc)
            return {}

    async def _load_stock_industry_map(
        self,
        db: Optional[AsyncSession],
        codes: List[str],
    ) -> Dict[str, Tuple[str, str]]:
        """Map 6-digit stock_code -> (stock_name, industry) from Stock table."""
        if not codes:
            return {}
        try:
            async with async_session_maker() as session:
                stmt = select(Stock.stock_code, Stock.stock_name, Stock.industry).where(Stock.stock_code.in_(codes))
                rows = (await session.execute(stmt)).all()
                return {
                    from_thscode(r.stock_code): (str(r.stock_name or ""), str(r.industry or ""))
                    for r in rows
                }
        except Exception:
            return {}

    async def _load_checkpoint_rows(
        self,
        db: Optional[AsyncSession],
        trade_date_str: str,
        direction: Optional[str] = None,
    ) -> Dict[str, Dict[str, AuctionCheckpointSnapshot]]:
        try:
            async with async_session_maker() as session:
                stmt = select(AuctionCheckpointSnapshot).where(
                    AuctionCheckpointSnapshot.trade_date == trade_date_str
                )
                if direction:
                    stmt = stmt.where(AuctionCheckpointSnapshot.direction == direction)
                rows = (await session.execute(stmt)).scalars().all()
                grouped: Dict[str, Dict[str, AuctionCheckpointSnapshot]] = {}
                for r in rows:
                    grouped.setdefault(r.stock_code, {})[r.checkpoint] = r
                return grouped
        except Exception as exc:
            logger.debug("_load_checkpoint_rows skipped ({}): {}", trade_date_str, exc)
            return {}

    async def _load_lhb_items_for_date(
        self,
        db: Optional[AsyncSession],
        active_date: str,
    ) -> Tuple[str, Dict[str, Dict[str, Any]]]:
        """Load LHB archive map for the active/latest trade date (0 upstream calls when archived)."""
        lhb_date = active_date
        raw_items: List[Dict[str, Any]] = []
        try:
            async with async_session_maker() as session:
                stmt = (
                    select(HiThinkDailyArchive)
                    .where(HiThinkDailyArchive.archive_type == "lhb_all")
                    .order_by(desc(HiThinkDailyArchive.trade_date))
                    .limit(3)
                )
                arc_rows = (await session.execute(stmt)).scalars().all()
                chosen = next((a for a in arc_rows if a.trade_date <= active_date), arc_rows[0] if arc_rows else None)
                if chosen and isinstance(chosen.payload_json, dict):
                    lhb_date = chosen.trade_date
                    raw_items = list(chosen.payload_json.get("stock_items") or [])
        except Exception:
            pass

        if not raw_items and hithink_finance_service.is_configured():
            try:
                res = await hithink_finance_service.get_dragon_tiger_list(board_type="all")
                lhb_date = str((res.get("data") or {}).get("trade_date") or lhb_date)
                raw_items = list((res.get("data") or {}).get("stock_items") or [])
            except Exception:
                pass

        lhb_map: Dict[str, Dict[str, Any]] = {}
        for item in raw_items:
            code = from_thscode(item.get("ticker") or item.get("thscode") or "")
            if len(code) != 6 or code in lhb_map:
                continue
            concepts = [c.get("name") for c in (item.get("concept_list") or []) if c.get("name")][:2]
            lhb_map[code] = {
                "stock_name": str(item.get("name") or ""),
                "lhb_net_value": item.get("net_value"),
                "lhb_org_net_value": item.get("org_net_value"),
                "lhb_hot_money_net_value": item.get("hot_money_net_value"),
                "yesterday_change_pct": round(float(item.get("change") or 0) * 100.0, 2),
                "lhb_trade_date": lhb_date,
                "concepts": concepts,
                "limit_reason": str(item.get("limit_reason") or ""),
            }
        return lhb_date, lhb_map

    async def _fetch_opp_items(
        self,
        *,
        trade_date: str,
        warn_types: str,
        pages: int = 2,
        force: bool = False,
    ) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        for p in range(1, max(pages, 1) + 1):
            try:
                res = await hithink_finance_service.get_auction_opportunities(
                    trade_date=trade_date,
                    market="a_share",
                    exclude_st=False,
                    warn_types=warn_types,
                    page=p,
                    size=20,
                    force=force,
                )
                data = res.get("data") or {}
                batch = data.get("item") or []
                items.extend(batch)
                if not (data.get("pagination") or {}).get("has_next"):
                    break
            except HiThinkFinanceError as exc:
                if exc.api_code == 3002:
                    break
                logger.debug("fetch_opp_items skipped ({}, {}): {}", trade_date, warn_types, exc)
                break
            except Exception as exc:
                logger.debug("fetch_opp_items error: {}", exc)
                break
        return items

    async def _get_daily_universe(
        self,
        db: AsyncSession,
        active_date: str,
        prev_date: Optional[str],
        *,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Build & cache the enriched daily auction universe so ALL 10 tabs switch in <30ms."""
        now_ts = time.monotonic()
        if not force and active_date in self._universe_cache:
            exp, cached = self._universe_cache[active_date]
            if now_ts < exp:
                return cached

        async with self._universe_lock:
            now_ts = time.monotonic()
            if not force and active_date in self._universe_cache:
                exp, cached = self._universe_cache[active_date]
                if now_ts < exp:
                    return cached

            review_cur, review_prev, ckpt_map, (lhb_date, lhb_map) = await asyncio.gather(
                self._load_review_map(db, active_date),
                self._load_review_map(db, prev_date),
                self._load_checkpoint_rows(db, active_date),
                self._load_lhb_items_for_date(db, active_date),
            )

            # Concurrently fetch the 4 core HiThink auction opportunity buckets (only 4-6 cached calls total)
            opp_bid: List[Dict[str, Any]] = []
            opp_grab: List[Dict[str, Any]] = []
            opp_dump: List[Dict[str, Any]] = []
            opp_down: List[Dict[str, Any]] = []
            if hithink_finance_service.is_configured():
                opp_bid, opp_grab, opp_dump, opp_down = await asyncio.gather(
                    self._fetch_opp_items(trade_date=active_date, warn_types="68710,68715", pages=2, force=force),
                    self._fetch_opp_items(trade_date=active_date, warn_types="68713,68717", pages=2, force=force),
                    self._fetch_opp_items(trade_date=active_date, warn_types="68714,68712,68718", pages=2, force=force),
                    self._fetch_opp_items(trade_date=active_date, warn_types="68711,68716", pages=2, force=force),
                )

            # Assemble master pool keyed by 6-digit stock_code
            pool: Dict[str, Dict[str, Any]] = {}

            def _ensure(code: str, name: str = "") -> Dict[str, Any]:
                if code not in pool:
                    pool[code] = {
                        "stock_code": code,
                        "stock_name": name or code,
                        "warn_types": set(),
                        "warn_names": [],
                        "warn_timestamp": None,
                        "auction_price": None,
                        "auction_pct": None,
                        "auction_amount": None,
                        "auction_unmatched": None,
                        "seal_amount_yuan": None,
                        "previous_amount": None,
                        "auction_turnover_pct": None,
                        "auction_yesterday_ratio_pct": None,
                        "auction_volume_ratio": None,
                        "float_market_cap": None,
                        "current_price": None,
                        "current_change_pct": None,
                        "yesterday_change_pct": None,
                        "board_label": "",
                        "concepts": [],
                        "is_yesterday_limit_up": False,
                        "is_yesterday_broken": False,
                        "is_yesterday_failed": False,
                        "has_lhb": False,
                        "lhb_net_value": None,
                        "lhb_org_net_value": None,
                        "lhb_hot_money_net_value": None,
                        "lhb_trade_date": None,
                        "seal_0915": None,
                        "seal_0920": None,
                        "seal_0925": None,
                    }
                elif name and (not pool[code]["stock_name"] or pool[code]["stock_name"] == code):
                    pool[code]["stock_name"] = name
                return pool[code]

            # 1. Seed from checkpoints (preserve true unmatched seal when captured!)
            for code, ckpts in ckpt_map.items():
                ref = ckpts.get("0925") or ckpts.get("0920") or ckpts.get("0915")
                if not ref:
                    continue
                row = _ensure(code, ref.stock_name)

                def _ckpt_seal(c_obj: Optional[AuctionCheckpointSnapshot]) -> Optional[float]:
                    if not c_obj:
                        return None
                    unm = _unmatched_seal_only(c_obj.auction_price, c_obj.auction_unmatched)
                    if unm is not None:
                        return unm
                    return float(c_obj.seal_amount_yuan) if c_obj.seal_amount_yuan else None

                row["seal_0915"] = _ckpt_seal(ckpts.get("0915"))
                row["seal_0920"] = _ckpt_seal(ckpts.get("0920"))
                row["seal_0925"] = _ckpt_seal(ckpts.get("0925"))
                row["ckpt_direction"] = (
                    (ckpts.get("0925") or ckpts.get("0920") or ckpts.get("0915")).direction
                )
                row["had_up_seal"] = any(
                    ckpts.get(k)
                    and ckpts[k].direction == "up"
                    and (_ckpt_seal(ckpts[k]) or 0) >= 15_000_000
                    for k in ("0915", "0920")
                )
                row["had_down_seal"] = any(
                    ckpts.get(k)
                    and ckpts[k].direction == "down"
                    and (_ckpt_seal(ckpts[k]) or 0) >= 10_000_000
                    for k in ("0915", "0920")
                )
                if ref.auction_pct is not None:
                    row["auction_pct"] = round(float(ref.auction_pct), 2)
                if ref.auction_amount is not None:
                    row["auction_amount"] = float(ref.auction_amount)
                if ref.auction_unmatched is not None:
                    row["auction_unmatched"] = float(ref.auction_unmatched)
                if ref.seal_amount_yuan is not None:
                    row["seal_amount_yuan"] = float(ref.seal_amount_yuan)
                if ref.float_market_cap is not None:
                    row["float_market_cap"] = float(ref.float_market_cap)

            # 2. Seed from HiThink opportunity buckets
            for bucket in (opp_bid, opp_grab, opp_dump, opp_down):
                for item in bucket:
                    code = from_thscode(item.get("ticker") or item.get("thscode") or "")
                    if len(code) != 6:
                        continue
                    row = _ensure(code, str(item.get("name") or ""))
                    wt = str(item.get("warn_type") or "")
                    wn = str(item.get("warn_name") or AUCTION_WARN_LABELS.get(wt, ""))
                    if wt:
                        row["warn_types"].add(wt)
                    if wn and wn not in row["warn_names"]:
                        row["warn_names"].append(wn)
                    if item.get("warn_timestamp") and not row["warn_timestamp"]:
                        row["warn_timestamp"] = item.get("warn_timestamp")
                    if row["auction_price"] is None and item.get("bid_price") is not None:
                        row["auction_price"] = float(item.get("bid_price"))
                    if row["auction_pct"] is None and item.get("bid_change_ratio") is not None:
                        row["auction_pct"] = round(float(item.get("bid_change_ratio")) * 100.0, 2)
                    if row["auction_amount"] is None and item.get("bid_amount") is not None:
                        row["auction_amount"] = float(item.get("bid_amount"))
                    if row["previous_amount"] is None and item.get("previous_amount") is not None:
                        row["previous_amount"] = float(item.get("previous_amount"))

            # 3. Seed from previous-day review (昨日涨停 / 昨炸板 / 昨断板)
            for code, rev in review_prev.items():
                is_y_lu = bool(rev.today_sealed_close)
                is_y_brk = bool(rev.today_broken)
                is_y_fail = bool((rev.yesterday_continuous_days or 0) >= 2 and not rev.today_sealed_close)
                if not (is_y_lu or is_y_brk or is_y_fail):
                    continue
                row = _ensure(code, rev.stock_name)
                row["is_yesterday_limit_up"] = is_y_lu
                row["is_yesterday_broken"] = is_y_brk
                row["is_yesterday_failed"] = is_y_fail
                row["yesterday_change_pct"] = rev.change_pct
                if row["previous_amount"] is None and rev.amount:
                    # MarketReviewStockDaily.amount is stored in 万元; convert to 元
                    amt_val = float(rev.amount)
                    row["previous_amount"] = amt_val * 10000.0 if amt_val < 1e7 else amt_val

            # 4. Seed from LHB archive (昨上榜)
            for code, lhb in lhb_map.items():
                row = _ensure(code, lhb.get("stock_name", ""))
                row["has_lhb"] = True
                row["lhb_net_value"] = lhb.get("lhb_net_value")
                row["lhb_org_net_value"] = lhb.get("lhb_org_net_value")
                row["lhb_hot_money_net_value"] = lhb.get("lhb_hot_money_net_value")
                row["lhb_trade_date"] = lhb.get("lhb_trade_date") or lhb_date
                if row["yesterday_change_pct"] is None:
                    row["yesterday_change_pct"] = lhb.get("yesterday_change_pct")

            # 5. Also include today's sealed limit-ups from current review (ensures 100% recall on 竞价涨停!)
            for code, rev in review_cur.items():
                if rev.today_sealed_close or (rev.change_pct is not None and rev.change_pct <= -9.5):
                    _ensure(code, rev.stock_name)

            # Keep up to 450 stocks so grab/dump/broken/failed/green tabs are NEVER truncated!
            all_codes = list(pool.keys())[:450]
            live_bidding = self._is_live_bidding_stage(active_date)
            snap_stage = "live" if live_bidding else "final"
            industry_map, snaps, quotes = await asyncio.gather(
                self._load_stock_industry_map(db, all_codes),
                (
                    hithink_finance_service.get_auction_snapshots_batch(all_codes, stage=snap_stage, force=force)
                    if hithink_finance_service.is_configured()
                    else asyncio.sleep(0, result={})
                ),
                tencent_api.get_quotes_batch(all_codes),
                return_exceptions=True,
            )
            industry_map = industry_map if isinstance(industry_map, dict) else {}
            snaps = snaps if isinstance(snaps, dict) else {}
            quotes = quotes if isinstance(quotes, dict) else {}

            now_cn = datetime.now(CN_TZ)
            final_rows: Dict[str, Dict[str, Any]] = {}
            for code in all_codes:
                row = pool[code]
                snap = snaps.get(code) or {}
                q = quotes.get(code) or {}
                cur_rev = review_cur.get(code)
                prev_rev = review_prev.get(code)
                lhb = lhb_map.get(code)
                st_name, st_ind = industry_map.get(code, ("", ""))

                name = snap.get("name") or q.get("name") or (cur_rev.stock_name if cur_rev else "") or st_name or row["stock_name"]
                row["stock_name"] = str(name or code)

                if snap:
                    if snap.get("auction_price") is not None:
                        row["auction_price"] = float(snap["auction_price"])
                    if snap.get("auction_pct") is not None:
                        row["auction_pct"] = round(float(snap["auction_pct"]), 2)
                    if snap.get("auction_amount") is not None:
                        row["auction_amount"] = float(snap["auction_amount"])
                    if snap.get("auction_unmatched") is not None:
                        row["auction_unmatched"] = float(snap["auction_unmatched"])
                    if snap.get("auction_turnover_pct") is not None:
                        row["auction_turnover_pct"] = round(float(snap["auction_turnover_pct"]), 2)
                    if snap.get("auction_yesterday_ratio_pct") is not None:
                        row["auction_yesterday_ratio_pct"] = round(float(snap["auction_yesterday_ratio_pct"]), 2)
                    if snap.get("auction_volume_ratio") is not None:
                        row["auction_volume_ratio"] = round(float(snap["auction_volume_ratio"]), 2)
                    if snap.get("float_market_cap") is not None:
                        row["float_market_cap"] = float(snap["float_market_cap"])

                if q:
                    row["current_price"] = q.get("price") or row["current_price"]
                    # During 09:15-09:25 live bidding, Tencent change_pct is 0; mirror live auction_pct
                    if live_bidding and row["auction_pct"] is not None:
                        row["current_change_pct"] = row["auction_pct"]
                    else:
                        row["current_change_pct"] = q.get("change_pct")
                    if not row["float_market_cap"] and q.get("circulating_value"):
                        row["float_market_cap"] = float(q["circulating_value"]) * 1e8

                if row["current_change_pct"] is None and cur_rev and cur_rev.change_pct is not None:
                    row["current_change_pct"] = round(float(cur_rev.change_pct), 2)

                # Compute true unmatched seal value separately from matched auction_amount
                auc_px = row["auction_price"]
                auc_unm = row["auction_unmatched"]
                auc_amt = row["auction_amount"]
                true_unmatched_seal = _unmatched_seal_only(auc_px, auc_unm)
                if true_unmatched_seal is not None:
                    row["seal_amount_yuan"] = true_unmatched_seal
                elif row["seal_amount_yuan"] is None:
                    row["seal_amount_yuan"] = auc_amt

                thresh = _limit_threshold_pct(code, row["stock_name"])
                auc_pct = float(row["auction_pct"] or 0)
                row["is_auction_limit_up"] = auc_pct >= thresh
                row["is_auction_limit_down"] = auc_pct <= -thresh

                # Live 09:15-09:25 updates feed straight into current active checkpoint slot
                live_seal_val = true_unmatched_seal if true_unmatched_seal is not None else auc_amt
                if live_bidding and live_seal_val:
                    if now_cn.minute < 20:
                        if row["seal_0915"] is None:
                            row["seal_0915"] = live_seal_val
                        row["seal_0925"] = live_seal_val
                    else:
                        if row["seal_0920"] is None:
                            row["seal_0920"] = live_seal_val
                        row["seal_0925"] = live_seal_val
                elif row["seal_0925"] is None:
                    # After 09:25: for limit-up/down sealed stocks show seal; for broken stocks show unmatched or matched
                    if row["is_auction_limit_up"] or row["is_auction_limit_down"]:
                        row["seal_0925"] = true_unmatched_seal or auc_amt
                    elif true_unmatched_seal:
                        row["seal_0925"] = true_unmatched_seal
                    else:
                        row["seal_0925"] = auc_amt

                if row["auction_yesterday_ratio_pct"] is None and auc_amt and row["previous_amount"] and row["previous_amount"] > 0:
                    row["auction_yesterday_ratio_pct"] = round((float(auc_amt) / float(row["previous_amount"])) * 100.0, 2)

                # Multi-source concept enrichment: cur_rev -> prev_rev -> lhb -> Stock.industry
                concepts: List[str] = []
                if cur_rev and cur_rev.limit_up_reason:
                    concepts = _split_concepts(cur_rev.limit_up_reason)
                if not concepts and prev_rev and prev_rev.limit_up_reason:
                    concepts = _split_concepts(prev_rev.limit_up_reason)
                if not concepts and lhb:
                    concepts = lhb.get("concepts") or _split_concepts(lhb.get("limit_reason"))
                if not concepts and st_ind:
                    concepts = [st_ind]
                row["concepts"] = concepts[:2]

                direction = "down" if auc_pct <= -4.5 or row.get("ckpt_direction") == "down" else "up"
                row["board_label"] = _format_board_label(cur_rev, prev_rev, direction)
                row["warn_name"] = row["warn_names"][0] if row["warn_names"] else ""
                row["warn_types_list"] = sorted(row["warn_types"])
                del row["warn_types"]
                del row["warn_names"]

                final_rows[code] = row

            universe = {
                "active_date": active_date,
                "prev_date": prev_date,
                "lhb_date": lhb_date,
                "snap_stage": snap_stage,
                "rows": final_rows,
            }
            if live_bidding:
                # Slow metadata universe refreshes every 12s while 1s Tencent pump updates live prices/seals every 1s!
                ttl = 12
            elif active_date == today_cn().isoformat():
                ttl = 120
            else:
                ttl = 1800
            self._universe_cache[active_date] = (time.monotonic() + ttl, universe)
            self._last_universe_refresh_ts = time.monotonic()
            return universe

    async def refresh_live_quotes_fast(self, active_date: Optional[str] = None) -> bool:
        """1-second ultra-fast quote & call-auction seal overlay via parallel Tencent batch (~180ms, 0 HiThink calls)."""
        target_date = active_date or today_cn().isoformat()
        cached_entry = self._universe_cache.get(target_date)
        if not cached_entry:
            # Bootstrap universe once if not warm yet
            _, _, prev_date, _ = await self._resolve_active_and_prev_dates(None, target_date)
            await self._get_daily_universe(None, target_date, prev_date, force=False)
            cached_entry = self._universe_cache.get(target_date)
            if not cached_entry:
                return False

        _, universe = cached_entry
        rows_map: Dict[str, Dict[str, Any]] = universe.get("rows") or {}
        if not rows_map:
            return False

        now_cn = datetime.now(CN_TZ)
        is_live_bidding = self._is_live_bidding_stage(target_date)
        is_intraday = (
            target_date == today_cn().isoformat()
            and now_cn.weekday() < 5
            and (
                (now_cn.hour == 9 and now_cn.minute >= 14)
                or (10 <= now_cn.hour < 15)
                or (now_cn.hour == 15 and now_cn.minute <= 2)
            )
        )
        if not is_intraday:
            return False

        # Periodically refresh slow universe discovery in background every 12s during live auction
        if is_live_bidding and (time.monotonic() - self._last_universe_refresh_ts) >= 12.0:
            self._last_universe_refresh_ts = time.monotonic()

            async def _bg_refresh_universe():
                try:
                    _, _, prev_d, _ = await self._resolve_active_and_prev_dates(None, target_date)
                    await self._get_daily_universe(None, target_date, prev_d, force=True)
                except Exception:
                    pass

            asyncio.create_task(_bg_refresh_universe())

        codes = list(rows_map.keys())[:320]
        quotes = await tencent_api.get_quotes_batch(codes)
        if not quotes:
            return False

        tm_str = now_cn.strftime("%H:%M:%S")
        day_ticks = self._live_tick_history.setdefault(target_date, {})

        for code, q in quotes.items():
            row = rows_map.get(code)
            if not row:
                continue
            pre_close = float(q.get("pre_close") or 0)
            px = float(q.get("price") or 0)
            b1 = float(q.get("bid1_price") or 0)
            b1v = float(q.get("bid1_volume") or 0)
            b2 = float(q.get("bid2_price") or 0)
            b2v = float(q.get("bid2_volume") or 0)
            a1 = float(q.get("ask1_price") or 0)
            a1v = float(q.get("ask1_volume") or 0)
            a2 = float(q.get("ask2_price") or 0)
            a2v = float(q.get("ask2_volume") or 0)

            if is_live_bidding:
                # 09:15-09:25 Level-1 call auction: bid1/ask1 = virtual match price & matched hands, bid2v/ask2v = unmatched seal
                v_px = b1 if b1 > 0 else (a1 if a1 > 0 else px)
                if v_px > 0 and pre_close > 0:
                    v_pct = round(((v_px - pre_close) / pre_close) * 100.0, 2)
                    matched_hands = b1v if b1 > 0 else a1v
                    matched_yuan = round(v_px * matched_hands * 100.0, 2)
                    unm_bid_yuan = round(v_px * b2v * 100.0, 2) if (b2 == 0 and b2v > 0) else 0.0
                    unm_ask_yuan = round(v_px * a2v * 100.0, 2) if (a2 == 0 and a2v > 0) else 0.0
                    unm_seal = max(unm_bid_yuan, unm_ask_yuan)
                    display_seal = unm_seal if unm_seal > 0 else matched_yuan

                    row["auction_price"] = v_px
                    row["auction_pct"] = v_pct
                    row["current_price"] = v_px
                    row["current_change_pct"] = v_pct
                    row["auction_amount"] = matched_yuan
                    row["auction_unmatched"] = b2v if unm_bid_yuan >= unm_ask_yuan else -a2v
                    row["seal_amount_yuan"] = display_seal

                    thresh = _limit_threshold_pct(code, row.get("stock_name"))
                    row["is_auction_limit_up"] = v_pct >= thresh
                    row["is_auction_limit_down"] = v_pct <= -thresh

                    # Update live 09:15 / 09:20 baselines once, and ALWAYS overwrite live seal_0925 so withdrawals drop immediately!
                    if now_cn.minute == 15 and row.get("seal_0915") is None and display_seal > 0:
                        row["seal_0915"] = display_seal
                    if now_cn.minute == 20 and row.get("seal_0920") is None and display_seal > 0:
                        row["seal_0920"] = display_seal
                    row["seal_0925"] = unm_seal if (row["is_auction_limit_up"] or row["is_auction_limit_down"]) else display_seal
                    if v_pct >= thresh and unm_bid_yuan >= 15_000_000:
                        row["had_up_seal"] = True
                    elif v_pct <= -thresh and unm_ask_yuan >= 10_000_000:
                        row["had_down_seal"] = True

                    # Record 1-second live tick curve in RAM for zero-latency AuctionTickDrawer!
                    buf = day_ticks.setdefault(code, [])
                    if not buf or buf[-1]["time"] != tm_str:
                        buf.append({
                            "time": tm_str,
                            "price": v_px,
                            "pct": v_pct,
                            "volume_hands": matched_hands,
                            "amount_yuan": matched_yuan,
                            "seal_yuan": unm_seal,
                            "pre_close": pre_close,
                            "name": row.get("stock_name") or code,
                        })
                        if len(buf) > 700:
                            del buf[:-700]
            else:
                # 09:25-15:00 continuous trading: update live current price & change_pct every tick
                if px > 0:
                    row["current_price"] = px
                if q.get("change_pct") is not None:
                    row["current_change_pct"] = round(float(q["change_pct"]), 2)
                if not row.get("float_market_cap") and q.get("circulating_value"):
                    row["float_market_cap"] = float(q["circulating_value"]) * 1e8

        universe["snap_stage"] = "live" if is_live_bidding else "final"
        return True

    async def build_ws_push_payload(
        self,
        *,
        tab: str = "limit_up_bid",
        market: str = "a_share",
        exclude_st: bool = True,
        trade_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Build combined overview + active ranking payload directly from RAM (<5ms)."""
        overview, ranking = await asyncio.gather(
            self.get_overview(None, trade_date=trade_date, exclude_st=exclude_st, force=False),
            self.get_ranking(None, tab=tab, trade_date=trade_date, market=market, exclude_st=exclude_st, force=False),
        )
        return {
            "overview": overview,
            "ranking": ranking,
            "server_time": datetime.now(CN_TZ).strftime("%H:%M:%S"),
        }

    async def _build_historical_red_zone(
        self,
        db: AsyncSession,
        trade_date_str: str,
        *,
        exclude_st: bool = True,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Build & cache a historical Red Zone column using checkpoints + MarketReviewStockDaily + HiThink opps."""
        cache_key = f"{trade_date_str}:{int(exclude_st)}"
        now_ts = time.monotonic()
        if not force and cache_key in self._hist_zone_cache:
            exp, cached = self._hist_zone_cache[cache_key]
            if now_ts < exp:
                return cached

        ckpt_map, review_map = await asyncio.gather(
            self._load_checkpoint_rows(db, trade_date_str, "up"),
            self._load_review_map(db, trade_date_str),
        )
        opp_items: List[Dict[str, Any]] = []
        if hithink_finance_service.is_configured():
            opp_items = await self._fetch_opp_items(
                trade_date=trade_date_str,
                warn_types="68710,68715,68713",
                pages=2,
                force=force,
            )

        candidates: Dict[str, Dict[str, Any]] = {}
        has_ckpts = any(("0915" in c or "0920" in c) for c in ckpt_map.values())

        for code, ckpts in ckpt_map.items():
            ref = ckpts.get("0925") or ckpts.get("0920") or ckpts.get("0915")
            if not ref:
                continue
            rev = review_map.get(code)
            sname = ref.stock_name or (rev.stock_name if rev else code)
            if exclude_st and _is_st_name(sname):
                continue
            candidates[code] = {
                "stock_code": code,
                "stock_name": sname,
                "board_label": _format_board_label(rev, None, "up") or ref.board_label,
                "concepts": _split_concepts(rev.limit_up_reason if rev else "") or (ref.concepts_json or []),
                "seal_0915": ckpts["0915"].seal_amount_yuan if "0915" in ckpts else None,
                "seal_0920": ckpts["0920"].seal_amount_yuan if "0920" in ckpts else None,
                "seal_0925": ckpts["0925"].seal_amount_yuan if "0925" in ckpts else None,
                "auction_pct": ref.auction_pct,
                "auction_amount": ref.auction_amount,
                "current_change_pct": round(float(rev.change_pct), 2) if (rev and rev.change_pct is not None) else None,
                "is_one_word": bool(ref.auction_pct is not None and ref.auction_pct >= _limit_threshold_pct(code, sname)),
            }

        for item in opp_items:
            code = from_thscode(item.get("ticker") or item.get("thscode") or "")
            if len(code) != 6:
                continue
            rev = review_map.get(code)
            sname = str(item.get("name") or (rev.stock_name if rev else code))
            if exclude_st and _is_st_name(sname):
                continue
            bid_pct = round(float(item.get("bid_change_ratio") or 0) * 100.0, 2)
            bid_amt = float(item.get("bid_amount") or 0)
            if code not in candidates:
                candidates[code] = {
                    "stock_code": code,
                    "stock_name": sname,
                    "board_label": _format_board_label(rev, None, "up"),
                    "concepts": _split_concepts(rev.limit_up_reason if rev else ""),
                    "seal_0915": None,
                    "seal_0920": None,
                    "seal_0925": bid_amt if bid_amt > 0 else None,
                    "auction_pct": bid_pct,
                    "auction_amount": bid_amt,
                    "current_change_pct": round(float(rev.change_pct), 2) if (rev and rev.change_pct is not None) else None,
                    "is_one_word": bid_pct >= _limit_threshold_pct(code, sname),
                }

        # Supplement with true call-auction one-word / high-board stocks from that day's MarketReviewStockDaily
        for code, rev in review_map.items():
            if not rev.today_sealed_close:
                continue
            if exclude_st and _is_st_name(rev.stock_name):
                continue
            is_auction_one_word = bool(
                rev.first_limit_time
                and rev.first_limit_time.hour == 9
                and rev.first_limit_time.minute == 25
                and rev.first_limit_time.second <= 15
            )
            if code not in candidates and (is_auction_one_word or (rev.today_continuous_days or 0) >= 2):
                rev_amt_yuan = float(rev.amount) * 10000.0 if (rev.amount and float(rev.amount) < 1e7) else float(rev.amount or 0)
                candidates[code] = {
                    "stock_code": code,
                    "stock_name": rev.stock_name,
                    "board_label": _format_board_label(rev, None, "up"),
                    "concepts": _split_concepts(rev.limit_up_reason),
                    "seal_0915": None,
                    "seal_0920": None,
                    "seal_0925": None,
                    "auction_pct": round(float(rev.change_pct), 2) if is_auction_one_word and rev.change_pct is not None else None,
                    "auction_amount": rev_amt_yuan if rev_amt_yuan > 0 else None,
                    "current_change_pct": round(float(rev.change_pct), 2) if rev.change_pct is not None else None,
                    "is_one_word": is_auction_one_word,
                }

        # Fill missing concepts from Stock.industry
        missing_codes = [c for c, v in candidates.items() if not v["concepts"]]
        if missing_codes:
            ind_map = await self._load_stock_industry_map(db, missing_codes)
            for c in missing_codes:
                _, ind = ind_map.get(c, ("", ""))
                if ind:
                    candidates[c]["concepts"] = [ind]

        rows = list(candidates.values())
        for r in rows:
            s15, s20 = r.get("seal_0915"), r.get("seal_0920")
            r["withdraw_warning"] = bool(s15 and s20 is not None and s15 > 0 and s20 < s15 * 0.5)

        rows.sort(
            key=lambda x: (
                1 if x.get("is_one_word") else 0,
                float(x.get("seal_0925") or 0),
                float(x.get("seal_0920") or 0),
                float(x.get("auction_amount") or 0),
                float(x.get("current_change_pct") or 0),
            ),
            reverse=True,
        )
        rows = rows[:35]
        one_word_count = sum(1 for r in rows if r.get("is_one_word"))
        total_seal = sum(float(r.get("seal_0925") or 0) for r in rows if r.get("is_one_word"))
        if total_seal == 0:
            total_seal = sum(float(r.get("seal_0925") or 0) for r in rows[:10])

        zone_res = {
            "trade_date": trade_date_str,
            "direction": "up",
            "is_active": False,
            "has_checkpoints": has_ckpts,
            "one_word_count": one_word_count,
            "total_seal_yuan": round(total_seal, 2),
            "items": rows,
        }
        self._hist_zone_cache[cache_key] = (time.monotonic() + 1800, zone_res)
        return zone_res

    async def get_overview(
        self,
        db: AsyncSession,
        *,
        trade_date: Optional[str] = None,
        exclude_st: bool = True,
        force: bool = False,
    ) -> Dict[str, Any]:
        active_date, three_days, prev_date, available_dates = await self._resolve_active_and_prev_dates(db, trade_date)

        universe_task = self._get_daily_universe(db, active_date, prev_date, force=force)
        benchmark_task = (
            hithink_finance_service.get_short_term_benchmark(trade_date=active_date, force=force)
            if hithink_finance_service.is_configured()
            else asyncio.sleep(0, result={"data": {"item": []}})
        )
        hist_tasks = [
            self._build_historical_red_zone(db, d, exclude_st=exclude_st, force=force)
            for d in three_days[1:]
        ]

        results = await asyncio.gather(universe_task, benchmark_task, *hist_tasks, return_exceptions=True)
        universe = results[0] if isinstance(results[0], dict) else {"rows": {}}
        bench_raw = results[1] if isinstance(results[1], dict) else {"data": {"item": []}}
        hist_zones = [z for z in results[2:] if isinstance(z, dict)]

        all_rows = [
            r for r in (universe.get("rows") or {}).values()
            if not exclude_st or not _is_st_name(r.get("stock_name"))
        ]

        # Build Active Red Zone (one-word limit-up + 09:15/09:20 big limit-up seal trials + strong bullish open)
        red_candidates = [
            r for r in all_rows
            if r.get("is_auction_limit_up")
            or r.get("had_up_seal")
            or (("68710" in r.get("warn_types_list", []) or "68715" in r.get("warn_types_list", [])) and float(r.get("auction_pct") or 0) >= 1.5)
            or (float(r.get("auction_pct") or 0) >= 3.0 and float(r.get("auction_amount") or 0) >= 10_000_000)
        ]
        for r in red_candidates:
            r["is_one_word"] = bool(r.get("is_auction_limit_up"))
            s15, s20 = r.get("seal_0915"), r.get("seal_0920")
            r["withdraw_warning"] = bool(s15 and s20 is not None and s15 > 0 and s20 < s15 * 0.5)

        red_candidates.sort(
            key=lambda x: (
                1 if x.get("is_auction_limit_up") else 0,
                float(x.get("seal_0925") or 0),
                float(x.get("seal_0920") or 0),
                float(x.get("auction_amount") or 0),
                float(x.get("seal_0915") or 0),
            ),
            reverse=True,
        )

        # Build Active Green Zone (limit-down / 09:15/09:20 big down seal trials / heavy gap down)
        green_candidates = [
            r for r in all_rows
            if r.get("is_auction_limit_down")
            or r.get("had_down_seal")
            or (("68711" in r.get("warn_types_list", []) or "68716" in r.get("warn_types_list", [])) and float(r.get("auction_pct") or 0) <= -2.0)
            or (float(r.get("auction_pct") or 0) <= -3.5)
        ]
        for r in green_candidates:
            r["is_one_word"] = bool(r.get("is_auction_limit_down"))
            s15, s20 = r.get("seal_0915"), r.get("seal_0920")
            r["withdraw_warning"] = bool(s15 and s20 is not None and s15 > 0 and s20 < s15 * 0.5)

        green_candidates.sort(
            key=lambda x: (
                1 if x.get("is_auction_limit_down") else 0,
                float(x.get("seal_0925") or 0),
                float(x.get("seal_0920") or 0),
                float(x.get("auction_amount") or 0),
                -float(x.get("auction_pct") or 0),
            ),
            reverse=True,
        )

        red_top = red_candidates[:40]
        green_top = green_candidates[:40]

        # Never block HTTP overview response waiting on slow Eastmoney ticks; enrich missing rows in background!
        latest_date = available_dates[0] if available_dates else active_date
        live_bidding = self._is_live_bidding_stage(active_date)
        if active_date == latest_date and not live_bidding:
            needs_enrich = any(
                (r.get("seal_0915") is None or r.get("seal_0920") is None)
                for r in (red_top[:12] + green_top[:12])
            )
            if needs_enrich and (self._bg_enrich_task is None or self._bg_enrich_task.done()):
                async def _bg_enrich(reds: List[Dict[str, Any]], greens: List[Dict[str, Any]]):
                    try:
                        await asyncio.gather(
                            self._enrich_rows_with_live_ticks(reds, limit=12, force=False),
                            self._enrich_rows_with_live_ticks(greens, limit=12, force=False),
                            return_exceptions=True,
                        )
                    except Exception:
                        pass

                self._bg_enrich_task = asyncio.create_task(_bg_enrich(red_top, green_top))

        red_has_ckpts = live_bidding or any((r.get("seal_0915") is not None or r.get("seal_0920") is not None) for r in red_top)
        green_has_ckpts = live_bidding or any((r.get("seal_0915") is not None or r.get("seal_0920") is not None) for r in green_top)

        red_one_word = sum(1 for r in red_top if r.get("is_auction_limit_up"))
        red_seal = sum(float(r.get("seal_0925") or r.get("seal_amount_yuan") or 0) for r in red_top if r.get("is_auction_limit_up"))

        active_red_zone = {
            "trade_date": active_date,
            "direction": "up",
            "is_active": True,
            "has_checkpoints": red_has_ckpts,
            "one_word_count": red_one_word,
            "total_seal_yuan": round(red_seal, 2),
            "items": red_top,
        }

        green_one_word = sum(1 for r in green_top if r.get("is_auction_limit_down"))
        green_seal = sum(float(r.get("seal_0925") or r.get("seal_amount_yuan") or 0) for r in green_top if r.get("is_auction_limit_down"))

        green_zone = {
            "trade_date": active_date,
            "direction": "down",
            "is_active": True,
            "has_checkpoints": green_has_ckpts,
            "one_word_count": green_one_word,
            "total_seal_yuan": round(green_seal, 2),
            "items": green_top,
        }

        now_cn = datetime.now(CN_TZ)
        in_live_auction = self._is_live_auction_window()

        return {
            "configured": hithink_finance_service.is_configured(),
            "active_date": active_date,
            "latest_date": latest_date,
            "snap_stage": universe.get("snap_stage") or ("live" if live_bidding else "final"),
            "live_auction_window": in_live_auction,
            "server_time": now_cn.strftime("%H:%M:%S"),
            "available_dates": available_dates,
            "benchmark": (bench_raw.get("data") or {}).get("item") or [],
            "red_zones": [active_red_zone, *hist_zones],
            "green_zone": green_zone,
        }

    async def get_ranking(
        self,
        db: AsyncSession,
        *,
        tab: str = "limit_up_bid",
        trade_date: Optional[str] = None,
        market: str = "a_share",
        exclude_st: bool = True,
        force: bool = False,
    ) -> Dict[str, Any]:
        active_date, _, prev_date, _ = await self._resolve_active_and_prev_dates(db, trade_date)
        universe = await self._get_daily_universe(db, active_date, prev_date, force=force)
        base_rows = [
            r for r in (universe.get("rows") or {}).values()
            if _matches_market(r["stock_code"], market)
            and (not exclude_st or not _is_st_name(r.get("stock_name")))
        ]

        rows: List[Dict[str, Any]] = []
        if tab == "limit_up_bid":
            rows = [
                r for r in base_rows
                if r.get("is_auction_limit_up")
                or ("68710" in r.get("warn_types_list", []))
                or ("68715" in r.get("warn_types_list", []))
            ]
            rows.sort(
                key=lambda x: (
                    1 if x.get("is_auction_limit_up") else 0,
                    float(x.get("seal_amount_yuan") or x.get("auction_amount") or 0),
                ),
                reverse=True,
            )

        elif tab == "yesterday_limit_up":
            rows = [r for r in base_rows if r.get("is_yesterday_limit_up")]
            rows.sort(key=lambda x: float(x.get("auction_pct") or -99), reverse=True)

        elif tab == "volume_surge":
            rows = [
                r for r in base_rows
                if float(r.get("auction_yesterday_ratio_pct") or 0) > 0
                and float(r.get("auction_amount") or 0) >= 3_000_000
            ]
            rows.sort(key=lambda x: float(x.get("auction_yesterday_ratio_pct") or 0), reverse=True)

        elif tab == "grab":
            rows = [
                r for r in base_rows
                if ("68713" in r.get("warn_types_list", [])) or ("68717" in r.get("warn_types_list", []))
            ]
            rows.sort(key=lambda x: float(x.get("auction_amount") or 0), reverse=True)

        elif tab == "dump_cancel":
            rows = [
                r for r in base_rows
                if ("68714" in r.get("warn_types_list", []))
                or ("68712" in r.get("warn_types_list", []))
                or ("68718" in r.get("warn_types_list", []))
            ]
            rows.sort(key=lambda x: float(x.get("auction_pct") or 0))

        elif tab == "yesterday_broken":
            rows = [r for r in base_rows if r.get("is_yesterday_broken")]
            rows.sort(key=lambda x: float(x.get("auction_pct") or -99), reverse=True)

        elif tab == "yesterday_failed":
            rows = [r for r in base_rows if r.get("is_yesterday_failed")]
            rows.sort(key=lambda x: float(x.get("auction_pct") or -99), reverse=True)

        elif tab == "yesterday_lhb":
            rows = [r for r in base_rows if r.get("has_lhb")]
            rows.sort(key=lambda x: float(x.get("auction_pct") or -99), reverse=True)

        elif tab == "auction_limit_up":
            rows = [r for r in base_rows if r.get("is_auction_limit_up")]
            rows.sort(key=lambda x: float(x.get("seal_amount_yuan") or x.get("auction_amount") or 0), reverse=True)

        elif tab == "auction_limit_down":
            rows = [r for r in base_rows if r.get("is_auction_limit_down")]
            rows.sort(key=lambda x: float(x.get("seal_amount_yuan") or x.get("auction_amount") or 0), reverse=True)

        return {
            "tab": tab,
            "trade_date": active_date,
            "prev_date": prev_date,
            "lhb_date": universe.get("lhb_date"),
            "count": len(rows),
            "items": rows[:60],
        }

    async def capture_checkpoint(
        self,
        db: AsyncSession,
        *,
        checkpoint: str = "0925",
        trade_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        if not hithink_finance_service.is_configured():
            return {"captured": 0, "checkpoint": checkpoint, "reason": "unconfigured"}

        active_date, _, prev_date, _ = await self._resolve_active_and_prev_dates(db, trade_date)
        stage = "live" if checkpoint in ("0915", "0920") else "final"

        up_opps, down_opps = await asyncio.gather(
            self._fetch_opp_items(trade_date=active_date, warn_types="68710,68715", pages=3, force=True),
            self._fetch_opp_items(trade_date=active_date, warn_types="68711,68716", pages=3, force=True),
        )
        review_prev = await self._load_review_map(db, prev_date) if prev_date else {}
        wl_rows = (await db.execute(select(WatchlistItem))).scalars().all()

        code_dir: Dict[str, str] = {}
        for item in up_opps:
            c = from_thscode(item.get("ticker") or item.get("thscode") or "")
            if len(c) == 6:
                code_dir[c] = "up"
        for item in down_opps:
            c = from_thscode(item.get("ticker") or item.get("thscode") or "")
            if len(c) == 6 and c not in code_dir:
                code_dir[c] = "down"
        for c, r in review_prev.items():
            if r.today_sealed_close and c not in code_dir:
                code_dir[c] = "up"
        for w in wl_rows:
            c = from_thscode(w.stock_code)
            if len(c) == 6 and c not in code_dir:
                code_dir[c] = "up"

        # Capture up to 280 stocks (chunked concurrently in 100s) so ALL Red & Green stocks are saved!
        target_codes = list(code_dir.keys())[:280]
        if not target_codes:
            return {"captured": 0, "checkpoint": checkpoint, "trade_date": active_date}

        snaps = await hithink_finance_service.get_auction_snapshots_batch(target_codes, stage=stage, force=True)
        now = datetime.now()
        captured = 0
        for code, snap in snaps.items():
            auc_pct = snap.get("auction_pct")
            direction = "down" if (auc_pct is not None and float(auc_pct) <= -5.0) else code_dir.get(code, "up")
            est_seal = _estimate_seal_yuan(snap.get("auction_price"), snap.get("auction_unmatched"), snap.get("auction_amount"))
            rev = review_prev.get(code)
            board_label = _format_board_label(None, rev, direction)
            concepts = _split_concepts(rev.limit_up_reason if rev else "")

            stmt = select(AuctionCheckpointSnapshot).where(
                AuctionCheckpointSnapshot.trade_date == active_date,
                AuctionCheckpointSnapshot.checkpoint == checkpoint,
                AuctionCheckpointSnapshot.stock_code == code,
            )
            existing = (await db.execute(stmt)).scalar_one_or_none()
            if existing is None:
                db.add(
                    AuctionCheckpointSnapshot(
                        trade_date=active_date,
                        checkpoint=checkpoint,
                        stock_code=code,
                        stock_name=str(snap.get("name") or (rev.stock_name if rev else code)),
                        direction=direction,
                        auction_price=snap.get("auction_price"),
                        auction_pct=auc_pct,
                        auction_amount=snap.get("auction_amount"),
                        auction_unmatched=snap.get("auction_unmatched"),
                        seal_amount_yuan=est_seal,
                        float_market_cap=snap.get("float_market_cap"),
                        board_label=board_label,
                        concepts_json=concepts,
                        updated_at=now,
                    )
                )
            else:
                existing.direction = direction
                existing.auction_price = snap.get("auction_price")
                existing.auction_pct = auc_pct
                existing.auction_amount = snap.get("auction_amount")
                existing.auction_unmatched = snap.get("auction_unmatched")
                existing.seal_amount_yuan = est_seal
                existing.float_market_cap = snap.get("float_market_cap")
                existing.updated_at = now
            captured += 1

        await db.commit()
        self._universe_cache.pop(active_date, None)
        return {"captured": captured, "checkpoint": checkpoint, "trade_date": active_date}

    async def backfill_ticks_to_checkpoints(
        self,
        db: Optional[AsyncSession] = None,
        *,
        trade_date: Optional[str] = None,
        red_limit: int = 30,
        green_limit: int = 20,
    ) -> Dict[str, Any]:
        """Backfill real 09:15 / 09:20 / 09:25 nodes from Eastmoney tick stream into SQLite checkpoints."""
        active_date, _, prev_date, available_dates = await self._resolve_active_and_prev_dates(db, trade_date)
        latest_date = available_dates[0] if available_dates else active_date
        if active_date != latest_date:
            return {
                "trade_date": active_date,
                "stocks_processed": 0,
                "rows_saved": 0,
                "skipped": True,
                "reason": f"实时逐笔回填仅支持最新交易日 ({latest_date})",
            }

        universe = await self._get_daily_universe(db, active_date, prev_date, force=False)
        all_rows = list((universe.get("rows") or {}).values())

        red_candidates = [
            r for r in all_rows
            if r.get("is_auction_limit_up")
            or ("68710" in r.get("warn_types_list", []))
            or ("68715" in r.get("warn_types_list", []))
            or (float(r.get("auction_pct") or 0) >= 3.0 and float(r.get("auction_amount") or 0) >= 5_000_000)
        ]
        red_candidates.sort(
            key=lambda x: (
                1 if x.get("is_auction_limit_up") else 0,
                float(x.get("seal_0925") or x.get("seal_amount_yuan") or x.get("auction_amount") or 0),
            ),
            reverse=True,
        )

        green_candidates = [
            r for r in all_rows
            if r.get("is_auction_limit_down")
            or ("68711" in r.get("warn_types_list", []))
            or ("68716" in r.get("warn_types_list", []))
            or (float(r.get("auction_pct") or 0) <= -3.5)
        ]
        green_candidates.sort(
            key=lambda x: (
                1 if x.get("is_auction_limit_down") else 0,
                -float(x.get("auction_pct") or 0),
                float(x.get("seal_0925") or x.get("seal_amount_yuan") or x.get("auction_amount") or 0),
            ),
            reverse=True,
        )

        selected: List[Tuple[str, Dict[str, Any]]] = []
        seen_codes = set()
        for r in red_candidates[:red_limit]:
            c = r["stock_code"]
            if c not in seen_codes:
                seen_codes.add(c)
                selected.append(("up", r))
        for r in green_candidates[:green_limit]:
            c = r["stock_code"]
            if c not in seen_codes:
                seen_codes.add(c)
                selected.append(("down", r))

        sem = asyncio.Semaphore(2)

        async def _fetch_one(direction: str, row: Dict[str, Any]):
            async with sem:
                info = await self.fetch_stock_auction_ticks(row["stock_code"], trade_date=active_date, force=False)
                await asyncio.sleep(0.25)
            return direction, row, info

        fetched = await asyncio.gather(*[_fetch_one(d, r) for d, r in selected], return_exceptions=True)

        now = datetime.now()
        stocks_processed = 0
        rows_saved = 0

        async with async_session_maker() as session:
            for item in fetched:
                if not isinstance(item, tuple):
                    continue
                direction, row, info = item
                ckpts = (info or {}).get("checkpoints") or {}
                if not any(ckpts.get(k) for k in ("0915", "0920", "0925")):
                    continue
                stocks_processed += 1
                code = row["stock_code"]
                for ckpt_key in ("0915", "0920", "0925"):
                    node = ckpts.get(ckpt_key)
                    if not node:
                        continue
                    matched_yuan = float(node.get("amount_yuan") or 0)
                    seal_val = matched_yuan
                    if ckpt_key == "0925":
                        cur_seal = float(row.get("seal_amount_yuan") or 0)
                        if cur_seal > matched_yuan:
                            seal_val = cur_seal
                    stmt = select(AuctionCheckpointSnapshot).where(
                        AuctionCheckpointSnapshot.trade_date == active_date,
                        AuctionCheckpointSnapshot.checkpoint == ckpt_key,
                        AuctionCheckpointSnapshot.stock_code == code,
                    )
                    existing = (await session.execute(stmt)).scalar_one_or_none()
                    if existing is None:
                        session.add(
                            AuctionCheckpointSnapshot(
                                trade_date=active_date,
                                checkpoint=ckpt_key,
                                stock_code=code,
                                stock_name=str(row.get("stock_name") or code),
                                direction=direction,
                                auction_price=node.get("price"),
                                auction_pct=node.get("pct") if node.get("pct") is not None else row.get("auction_pct"),
                                auction_amount=matched_yuan,
                                auction_unmatched=row.get("auction_unmatched") if ckpt_key == "0925" else None,
                                seal_amount_yuan=seal_val,
                                float_market_cap=row.get("float_market_cap"),
                                board_label=str(row.get("board_label") or ""),
                                concepts_json=list(row.get("concepts") or []),
                                updated_at=now,
                            )
                        )
                    else:
                        # NEVER overwrite real HiThink unmatched seal captured at 09:15/09:20/09:25!
                        has_real_unmatched = bool(existing.auction_unmatched and abs(float(existing.auction_unmatched)) > 0)
                        if not has_real_unmatched:
                            existing.direction = direction
                            existing.auction_price = node.get("price")
                            if node.get("pct") is not None:
                                existing.auction_pct = node.get("pct")
                            existing.auction_amount = matched_yuan
                            existing.seal_amount_yuan = max(float(existing.seal_amount_yuan or 0), seal_val)
                        existing.board_label = str(row.get("board_label") or existing.board_label or "")
                        if row.get("concepts"):
                            existing.concepts_json = list(row.get("concepts") or [])
                        existing.updated_at = now
                    rows_saved += 1
            await session.commit()

        self._universe_cache.pop(active_date, None)
        return {
            "trade_date": active_date,
            "stocks_processed": stocks_processed,
            "rows_saved": rows_saved,
            "checkpoints": ["0915", "0920", "0925"],
        }


auction_monitor_service = AuctionMonitorService()
