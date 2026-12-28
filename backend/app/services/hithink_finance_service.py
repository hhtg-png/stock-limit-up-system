"""Client, SQLite archival layer, and quota-saving cache for HiThink official Financial-API."""
from __future__ import annotations

import asyncio
import time
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import httpx
from loguru import logger
from sqlalchemy import desc, select

from app.config import settings
from app.services.lhb_seat_tags import classify_chip_structure, tag_department_seat
from app.utils.time_utils import CN_TZ, today_cn

NOTICE_RISK_KEYWORDS: Tuple[str, ...] = (
    "减持",
    "风险提示",
    "异常波动",
    "问询",
    "立案",
    "处罚",
    "亏损",
    "预亏",
    "终止",
    "质押",
    "警示",
    "退市",
    "违规",
    "冻结",
    "诉讼",
    "下修",
)


class HiThinkFinanceError(RuntimeError):
    """Raised when HiThink Financial-API returns an error or is not configured."""

    def __init__(self, message: str, *, status_code: int = 502, api_code: Optional[int] = None):
        super().__init__(message)
        self.status_code = status_code
        self.api_code = api_code


def to_thscode(stock_code: str) -> str:
    """Convert 6-digit A-share code to HiThink standard thscode (e.g. 002407 -> 002407.SZ)."""
    raw = str(stock_code or "").strip().upper()
    if "." in raw:
        return raw
    digits = "".join(ch for ch in raw if ch.isdigit())
    if len(digits) != 6:
        return raw
    if digits.startswith(("6", "9")):
        return f"{digits}.SH"
    if digits.startswith(("4", "8", "92")):
        return f"{digits}.BJ"
    return f"{digits}.SZ"


def from_thscode(thscode: str) -> str:
    """Extract 6-digit stock code from HiThink thscode."""
    raw = str(thscode or "").strip().upper()
    if "." in raw:
        raw = raw.split(".", 1)[0]
    digits = "".join(ch for ch in raw if ch.isdigit())
    return digits if len(digits) == 6 else raw


def detect_notice_risk_keywords(title: str) -> List[str]:
    """Return matched risk keywords for an announcement title."""
    text = str(title or "")
    return [kw for kw in NOTICE_RISK_KEYWORDS if kw in text]


class HiThinkFinanceService:
    """Quota-conscious async client for HiThink Financial-API with memory cache + SQLite archive."""

    def __init__(
        self,
        *,
        live_ttl_seconds: int = 600,
        history_ttl_seconds: int = 21600,
        max_cache_entries: int = 512,
    ):
        self.live_ttl_seconds = live_ttl_seconds
        self.history_ttl_seconds = history_ttl_seconds
        self.max_cache_entries = max_cache_entries
        self._cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._lock = asyncio.Lock()

        # Quota & cache telemetry (resets automatically on China date rollover)
        self._telemetry_date: str = today_cn().isoformat()
        self._api_calls_today: int = 0
        self._cache_hits_today: int = 0
        self._db_hits_today: int = 0
        self._last_error: Optional[str] = None

    def _ensure_telemetry_date(self) -> None:
        current = today_cn().isoformat()
        if current != self._telemetry_date:
            self._telemetry_date = current
            self._api_calls_today = 0
            self._cache_hits_today = 0
            self._db_hits_today = 0
            self._last_error = None

    def get_telemetry(self) -> Dict[str, Any]:
        self._ensure_telemetry_date()
        total = self._api_calls_today + self._cache_hits_today + self._db_hits_today
        saved = self._cache_hits_today + self._db_hits_today
        hit_rate = round((saved / total) * 100.0, 1) if total > 0 else 0.0
        return {
            "date": self._telemetry_date,
            "api_calls_today": self._api_calls_today,
            "cache_hits_today": self._cache_hits_today,
            "db_hits_today": self._db_hits_today,
            "total_requests_today": total,
            "cache_hit_rate": hit_rate,
            "memory_cache_entries": len(self._cache),
            "last_error": self._last_error,
        }

    def is_configured(self) -> bool:
        return bool((settings.HITHINK_FINANCE_API_KEY or "").strip())

    def _get_api_key(self) -> str:
        key = (settings.HITHINK_FINANCE_API_KEY or "").strip()
        if not key:
            raise HiThinkFinanceError(
                "未配置同花顺金融数据 API Key（HITHINK_FINANCE_API_KEY）",
                status_code=503,
            )
        return key

    def _ttl_for_date(self, trade_date: Optional[str], default_ttl: Optional[int] = None) -> int:
        if trade_date:
            try:
                parsed = date.fromisoformat(trade_date)
                if parsed < today_cn():
                    return self.history_ttl_seconds
            except ValueError:
                pass
        return default_ttl if default_ttl is not None else self.live_ttl_seconds

    def _is_historical_date(self, trade_date: Optional[str]) -> bool:
        if not trade_date:
            return False
        try:
            return date.fromisoformat(trade_date) < today_cn()
        except ValueError:
            return False

    def _put_memory_cache(self, cache_key: str, result: Dict[str, Any], ttl: int) -> None:
        if len(self._cache) >= self.max_cache_entries:
            oldest_key = min(self._cache.items(), key=lambda kv: kv[1][0])[0]
            self._cache.pop(oldest_key, None)
        self._cache[cache_key] = (time.monotonic() + ttl, result)

    async def _read_db_archive(
        self,
        archive_type: str,
        trade_date: Optional[str] = None,
    ) -> Optional[Tuple[str, Dict[str, Any]]]:
        """Read archived HiThink payload from SQLite/PostgreSQL if available."""
        try:
            from app.database import async_session_maker
            from app.models.hithink_archive import HiThinkDailyArchive

            async with async_session_maker() as session:
                stmt = select(HiThinkDailyArchive).where(
                    HiThinkDailyArchive.archive_type == archive_type
                )
                if trade_date:
                    stmt = stmt.where(HiThinkDailyArchive.trade_date == trade_date)
                else:
                    stmt = stmt.order_by(desc(HiThinkDailyArchive.trade_date)).limit(1)
                row = (await session.execute(stmt)).scalar_one_or_none()
                if row and isinstance(row.payload_json, dict):
                    return row.trade_date, row.payload_json
        except Exception as exc:
            logger.debug("HiThink DB archive read skipped ({}, {}): {}", archive_type, trade_date, exc)
        return None

    async def _write_db_archive(
        self,
        archive_type: str,
        trade_date: str,
        payload: Dict[str, Any],
    ) -> bool:
        """Persist HiThink daily snapshot into SQLite/PostgreSQL."""
        if not archive_type or not trade_date or not isinstance(payload, dict):
            return False
        try:
            from app.database import async_session_maker
            from app.models.hithink_archive import HiThinkDailyArchive

            async with async_session_maker() as session:
                stmt = select(HiThinkDailyArchive).where(
                    HiThinkDailyArchive.archive_type == archive_type,
                    HiThinkDailyArchive.trade_date == trade_date,
                )
                existing = (await session.execute(stmt)).scalar_one_or_none()
                now = datetime.now()
                if existing is None:
                    session.add(
                        HiThinkDailyArchive(
                            archive_type=archive_type,
                            trade_date=trade_date,
                            payload_json=payload,
                            created_at=now,
                            updated_at=now,
                        )
                    )
                else:
                    existing.payload_json = payload
                    existing.updated_at = now
                await session.commit()
                return True
        except Exception as exc:
            logger.debug("HiThink DB archive write skipped ({}, {}): {}", archive_type, trade_date, exc)
            return False

    async def _request(
        self,
        path: str,
        params: Dict[str, Any],
        *,
        trade_date: Optional[str] = None,
        ttl_override: Optional[int] = None,
        archive_type: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        self._ensure_telemetry_date()
        clean_params = {k: v for k, v in params.items() if v is not None and v != ""}
        cache_key = f"{path}|{sorted(clean_params.items())}"
        now_ts = time.monotonic()

        if not force and cache_key in self._cache:
            expires_at, cached = self._cache[cache_key]
            if now_ts < expires_at:
                self._cache_hits_today += 1
                return {**cached, "cache_hit": True}

        # Historical archive fast-path (0 upstream API calls)
        if not force and archive_type and trade_date and self._is_historical_date(trade_date):
            archived = await self._read_db_archive(archive_type, trade_date)
            if archived is not None:
                _, archived_data = archived
                self._db_hits_today += 1
                result = {
                    "data": archived_data,
                    "request_id": "db-archive",
                    "cache_hit": True,
                    "source": "archive",
                }
                self._put_memory_cache(cache_key, result, self.history_ttl_seconds)
                return result

        async with self._lock:
            now_ts = time.monotonic()
            if not force and cache_key in self._cache:
                expires_at, cached = self._cache[cache_key]
                if now_ts < expires_at:
                    self._cache_hits_today += 1
                    return {**cached, "cache_hit": True}

            api_key = self._get_api_key()
            base_url = (settings.HITHINK_FINANCE_BASE_URL or "https://fuyao.aicubes.cn").rstrip("/")
            url = f"{base_url}{path}"

            self._api_calls_today += 1
            try:
                async with httpx.AsyncClient(timeout=20.0) as client:
                    resp = await client.get(
                        url,
                        params=clean_params,
                        headers={
                            "X-api-key": api_key,
                            "Accept": "application/json",
                            "User-Agent": "stock-limit-up-system/1.0",
                        },
                    )
            except httpx.TimeoutException as exc:
                self._last_error = f"timeout:{path}"
                raise HiThinkFinanceError("同花顺官方接口请求超时，请稍后重试", status_code=504) from exc
            except Exception as exc:
                self._last_error = f"network:{path}"
                raise HiThinkFinanceError(f"同花顺官方接口网络异常: {exc}", status_code=502) from exc

            if resp.status_code == 429:
                self._last_error = f"429:{path}"
                raise HiThinkFinanceError(
                    "同花顺官方接口触发频率或日额度限制，请稍后再试",
                    status_code=429,
                )
            if resp.status_code in (401, 403):
                self._last_error = f"auth:{resp.status_code}"
                raise HiThinkFinanceError(
                    "同花顺 API Key 无效或已失效，请检查 HITHINK_FINANCE_API_KEY",
                    status_code=502,
                )

            try:
                payload = resp.json()
            except Exception as exc:
                self._last_error = f"non_json:{path}"
                raise HiThinkFinanceError(
                    f"同花顺官方接口返回非 JSON 响应 (HTTP {resp.status_code})",
                    status_code=502,
                ) from exc

            api_code = payload.get("code")
            if resp.status_code != 200 or api_code != 0:
                msg = str(payload.get("message") or f"HTTP {resp.status_code}")
                http_status = 400 if api_code in (1002, 1003) else 502
                if api_code != 3002:
                    self._last_error = f"code_{api_code}:{path}"
                    logger.warning("HiThink API error on {} ({}): code={} msg={}", path, clean_params, api_code, msg)
                raise HiThinkFinanceError(msg, status_code=http_status, api_code=api_code)

            data = payload.get("data") or {}
            resolved_date = str(data.get("trade_date") or trade_date or "")
            ttl = self._ttl_for_date(resolved_date, default_ttl=ttl_override)

            result = {
                "data": data,
                "request_id": payload.get("request_id") or "",
                "cache_hit": False,
                "source": "live",
            }
            self._put_memory_cache(cache_key, result, ttl)

            if archive_type and resolved_date:
                await self._write_db_archive(archive_type, resolved_date, data)

            return result

    # ------------------------------------------------------------------
    # Dragon-Tiger List, Limit-Up Statistics & Auction Opportunities
    # ------------------------------------------------------------------
    async def _compute_lhb_streaks(self, current_trade_date: str) -> Dict[str, int]:
        """Compute consecutive Dragon-Tiger appearance streaks from SQLite archive (0 API calls)."""
        if not current_trade_date:
            return {}
        try:
            from app.database import async_session_maker
            from app.models.hithink_archive import HiThinkDailyArchive

            async with async_session_maker() as session:
                stmt = (
                    select(HiThinkDailyArchive)
                    .where(
                        HiThinkDailyArchive.archive_type == "lhb_all",
                        HiThinkDailyArchive.trade_date < current_trade_date,
                    )
                    .order_by(desc(HiThinkDailyArchive.trade_date))
                    .limit(5)
                )
                rows = (await session.execute(stmt)).scalars().all()
                if not rows:
                    return {}
                prev_sets: List[set] = []
                for row in rows:
                    payload = row.payload_json if isinstance(row.payload_json, dict) else {}
                    codes = {
                        from_thscode(item.get("ticker") or item.get("thscode") or "")
                        for item in (payload.get("stock_items") or [])
                    }
                    prev_sets.append({c for c in codes if len(c) == 6})

                streaks: Dict[str, int] = {}
                for code in prev_sets[0]:
                    cnt = 1
                    for prev_set in prev_sets[1:]:
                        if code in prev_set:
                            cnt += 1
                        else:
                            break
                    streaks[code] = cnt
                return streaks
        except Exception as exc:
            logger.debug("Compute LHB streaks skipped: {}", exc)
            return {}

    async def get_dragon_tiger_list(
        self,
        *,
        board_type: str = "all",
        trade_date: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        if board_type not in ("all", "org", "hot_money"):
            raise HiThinkFinanceError("board_type 仅支持 all / org / hot_money", status_code=400)

        now_cn = datetime.now(CN_TZ)
        today_str = today_cn().isoformat()
        in_release_window = now_cn.weekday() < 5 and 16 <= now_cn.hour < 18
        ttl_override = 120 if (in_release_window and (not trade_date or trade_date == today_str)) else None

        res: Optional[Dict[str, Any]] = None
        # After 16:00 on trading days, HiThink's default date=None lags behind explicit date=today while batches roll out
        if not trade_date and now_cn.weekday() < 5 and now_cn.hour >= 16:
            try:
                today_res = await self._request(
                    "/api/a-share/special-data/dragon-tiger-list",
                    {"board_type": board_type, "date": today_str},
                    trade_date=today_str,
                    archive_type=f"lhb_{board_type}",
                    ttl_override=ttl_override,
                    force=force,
                )
                if (today_res.get("data") or {}).get("stock_items"):
                    res = today_res
            except HiThinkFinanceError:
                pass

        if res is None:
            res = await self._request(
                "/api/a-share/special-data/dragon-tiger-list",
                {"board_type": board_type, "date": trade_date},
                trade_date=trade_date,
                archive_type=f"lhb_{board_type}",
                ttl_override=ttl_override,
                force=force,
            )
        data = res.get("data") or {}
        stock_items = data.get("stock_items") or []
        resolved_date = str(data.get("trade_date") or trade_date or "")
        if stock_items and resolved_date:
            prev_streaks = await self._compute_lhb_streaks(resolved_date)
            enriched_items = []
            for item in stock_items:
                code = from_thscode(item.get("ticker") or item.get("thscode") or "")
                streak_days = 1 + prev_streaks.get(code, 0)
                org_net = float(item.get("org_net_value") or 0)
                hm_net = float(item.get("hot_money_net_value") or 0)
                chip_hints = []
                if streak_days >= 2:
                    chip_hints.append(f"连榜{streak_days}日")
                if org_net > 0 and hm_net > 0:
                    chip_hints.append("机构+游资共振")
                elif org_net > 0 and int(item.get("org_buy_num") or 0) >= 2:
                    chip_hints.append(f"{int(item.get('org_buy_num'))}机构买")
                enriched_items.append({**item, "streak_days": streak_days, "chip_hints": chip_hints})
            return {**res, "data": {**data, "stock_items": enriched_items}}
        return res

    async def _fetch_eastmoney_lhb_seats(
        self,
        stock_code: str,
        trade_date: str,
    ) -> Dict[str, Any]:
        """Fetch exact per-seat buy/sell/net amounts from Eastmoney (0 HiThink quota)."""
        six = from_thscode(stock_code)
        if len(six) != 6 or not trade_date:
            return {"buy": [], "sell": []}

        cache_key = f"em_lhb_seats|{six}|{trade_date}"
        now_ts = time.monotonic()
        if cache_key in self._cache:
            expires_at, cached = self._cache[cache_key]
            if now_ts < expires_at:
                return cached

        em_url = "https://datacenter-web.eastmoney.com/api/data/v1/get"
        flt = f'(SECURITY_CODE="{six}")(TRADE_DATE=\'{trade_date}\')'

        async def _query(report_name: str, sort_col: str) -> List[Dict[str, Any]]:
            params = {
                "reportName": report_name,
                "columns": "ALL",
                "filter": flt,
                "pageNumber": "1",
                "pageSize": "50",
                "sortTypes": "-1",
                "sortColumns": sort_col,
            }
            async with httpx.AsyncClient(timeout=8.0) as client:
                r = await client.get(em_url, params=params, headers={"User-Agent": "Mozilla/5.0"})
                r.raise_for_status()
                payload = r.json()
            return (payload.get("result") or {}).get("data") or []

        try:
            buy_rows, sell_rows = await asyncio.gather(
                _query("RPT_BILLBOARD_DAILYDETAILSBUY", "BUY"),
                _query("RPT_BILLBOARD_DAILYDETAILSSELL", "SELL"),
            )
            data = {"buy": buy_rows, "sell": sell_rows}
            ttl = self.history_ttl_seconds if self._is_historical_date(trade_date) else 3600
            self._put_memory_cache(cache_key, data, ttl)
            return data
        except Exception as exc:
            logger.debug("Eastmoney LHB seat enrichment skipped ({}, {}): {}", six, trade_date, exc)
            return {"buy": [], "sell": []}

    @staticmethod
    def _merge_lhb_seats(
        entry: Dict[str, Any],
        em_buy_rows: List[Dict[str, Any]],
        em_sell_rows: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Fuse HiThink department_id with Eastmoney exact per-seat buy/sell/net yuan."""
        is_3day = int(entry.get("range_days") or 1) == 3

        def _pick_group(rows: List[Dict[str, Any]], sort_key: str) -> List[Dict[str, Any]]:
            if not rows:
                return []
            grouped: Dict[str, List[Dict[str, Any]]] = {}
            for r in rows:
                exp = str(r.get("EXPLANATION") or "")
                grouped.setdefault(exp, []).append(r)

            chosen_exp = None
            for exp in grouped:
                exp_is_3day = ("连续三个交易日" in exp) or ("三日" in exp) or ("3个交易日" in exp)
                if exp_is_3day == is_3day:
                    chosen_exp = exp
                    break
            if chosen_exp is None:
                chosen_exp = next(iter(grouped.keys()))

            selected = list(grouped[chosen_exp])
            selected.sort(key=lambda r: float(r.get(sort_key) or 0), reverse=True)
            return selected[:5]

        def _norm_name(name: str) -> str:
            text = str(name or "").strip()
            for token in ("股份有限公司", "有限责任公司", "证券营业部", "营业部"):
                text = text.replace(token, "")
            return text

        def _attach_amounts(
            ths_depts: List[Dict[str, Any]],
            em_rows: List[Dict[str, Any]],
        ) -> List[Dict[str, Any]]:
            if not ths_depts:
                return [
                    {
                        "name": str(r.get("OPERATEDEPT_NAME") or ""),
                        "department_id": "THS59" if str(r.get("OPERATEDEPT_NAME") or "") == "机构专用" else "",
                        "buy_value": float(r.get("BUY") or 0),
                        "sell_value": float(r.get("SELL") or 0),
                        "net_value": float(r.get("NET") or 0),
                        "buy_ratio": r.get("TOTAL_BUYRIO"),
                        "sell_ratio": r.get("TOTAL_SELLRIO"),
                        "rise_prob_3day": r.get("RISE_PROBABILITY_3DAY"),
                    }
                    for r in em_rows
                ]

            used = set()
            enriched = []
            for idx, dep in enumerate(ths_depts):
                dep_name = str(dep.get("name") or "")
                dep_norm = _norm_name(dep_name)
                matched = None
                matched_idx = None

                # Pass 1: exact name
                for j, r in enumerate(em_rows):
                    if j in used:
                        continue
                    if str(r.get("OPERATEDEPT_NAME") or "").strip() == dep_name:
                        matched, matched_idx = r, j
                        break

                # Pass 2: normalized name match
                if matched is None and dep_norm:
                    for j, r in enumerate(em_rows):
                        if j in used:
                            continue
                        em_norm = _norm_name(r.get("OPERATEDEPT_NAME") or "")
                        if em_norm and (dep_norm in em_norm or em_norm in dep_norm):
                            matched, matched_idx = r, j
                            break

                # Pass 3: positional fallback when lists align
                if matched is None and idx < len(em_rows) and idx not in used:
                    matched, matched_idx = em_rows[idx], idx

                if matched is not None and matched_idx is not None:
                    used.add(matched_idx)
                    enriched.append(
                        {
                            **dep,
                            "buy_value": float(matched.get("BUY") or 0),
                            "sell_value": float(matched.get("SELL") or 0),
                            "net_value": float(matched.get("NET") or 0),
                            "buy_ratio": matched.get("TOTAL_BUYRIO"),
                            "sell_ratio": matched.get("TOTAL_SELLRIO"),
                            "rise_prob_3day": matched.get("RISE_PROBABILITY_3DAY"),
                        }
                    )
                else:
                    enriched.append({**dep})
            return enriched

        picked_buy = _pick_group(em_buy_rows, "BUY")
        picked_sell = _pick_group(em_sell_rows, "SELL")
        merged_buy = [
            {**d, **tag_department_seat(d.get("name", ""))}
            for d in _attach_amounts(entry.get("buy_departments") or [], picked_buy)
        ]
        merged_sell = [
            {**d, **tag_department_seat(d.get("name", ""))}
            for d in _attach_amounts(entry.get("sell_departments") or [], picked_sell)
        ]

        sample_em = (picked_buy or picked_sell or [None])[0]
        buy_total = sum(float(d.get("buy_value") or 0) for d in merged_buy) if any("buy_value" in d for d in merged_buy) else None
        sell_total = sum(float(d.get("sell_value") or 0) for d in merged_sell) if any("sell_value" in d for d in merged_sell) else None
        net_total = (buy_total - sell_total) if (buy_total is not None and sell_total is not None) else None
        chip_tags = classify_chip_structure(
            merged_buy,
            merged_sell,
            org_net_value=entry.get("org_net_value"),
            org_buy_num=entry.get("org_buy_num"),
            hot_money_net_value=entry.get("hot_money_net_value"),
        )

        return {
            **entry,
            "buy_departments": merged_buy,
            "sell_departments": merged_sell,
            "chip_tags": chip_tags,
            "explanation": str(sample_em.get("EXPLANATION") or "") if sample_em else entry.get("explanation"),
            "accum_amount": float(sample_em.get("ACCUM_AMOUNT") or 0) if (sample_em and sample_em.get("ACCUM_AMOUNT")) else None,
            "buy_total": buy_total,
            "sell_total": sell_total,
            "net_total": net_total,
        }

    async def get_stock_institution_detail(
        self,
        stock_code: str,
        *,
        trade_date: Optional[str] = None,
        range_days: Optional[int] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        thscode = to_thscode(stock_code)
        res = await self._request(
            "/api/a-share/special-data/dragon-tiger-stock-institution",
            {"thscode": thscode, "date": trade_date, "range_days": range_days},
            trade_date=trade_date,
            ttl_override=900,
            force=force,
        )
        data = res.get("data") or {}
        items = data.get("item") or []
        resolved_date = str(data.get("trade_date") or trade_date or "")
        if items:
            em_seats = (
                await self._fetch_eastmoney_lhb_seats(thscode, resolved_date)
                if resolved_date
                else {"buy": [], "sell": []}
            )
            merged_items = [
                self._merge_lhb_seats(entry, em_seats["buy"], em_seats["sell"])
                for entry in items
            ]
            return {**res, "data": {**data, "item": merged_items}}
        return res

    async def get_department_classic_record(
        self,
        department_id: str,
        *,
        force: bool = False,
    ) -> Dict[str, Any]:
        dep_id = str(department_id or "").strip()
        if not dep_id:
            raise HiThinkFinanceError("department_id 不能为空", status_code=400)
        return await self._request(
            "/api/a-share/special-data/dragon-tiger-department-classic-record",
            {"department_id": dep_id},
            ttl_override=3600,
            force=force,
        )

    async def get_department_history(
        self,
        department_id: str,
        *,
        page: int = 1,
        size: int = 30,
        min_net_buy_amount: Optional[float] = None,
        sort_field: str = "trade_date",
        sort_dir: str = "desc",
        force: bool = False,
    ) -> Dict[str, Any]:
        dep_id = str(department_id or "").strip()
        if not dep_id:
            raise HiThinkFinanceError("department_id 不能为空", status_code=400)
        if sort_field not in ("trade_date", "change_ratio", "net_buy_amount"):
            sort_field = "trade_date"
        if sort_dir not in ("asc", "desc"):
            sort_dir = "desc"
        return await self._request(
            "/api/a-share/special-data/dragon-tiger-department-history",
            {
                "department_id": dep_id,
                "page": max(page, 1),
                "size": min(max(size, 1), 100),
                "min_net_buy_amount": min_net_buy_amount,
                "sort_field": sort_field,
                "sort_dir": sort_dir,
            },
            ttl_override=1800,
            force=force,
        )

    async def get_limit_up_statistics(
        self,
        *,
        trade_date: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        return await self._request(
            "/api/a-share/special-data/limit-up-statistics",
            {"date": trade_date},
            trade_date=trade_date,
            archive_type="limit_stats",
            force=force,
        )

    async def get_auction_opportunities(
        self,
        *,
        trade_date: Optional[str] = None,
        market: str = "a_share",
        exclude_st: bool = True,
        warn_types: Optional[str] = None,
        page: int = 1,
        size: int = 20,
        force: bool = False,
    ) -> Dict[str, Any]:
        clamped_size = min(max(size, 1), 20)
        is_default_snapshot = (
            market == "a_share"
            and bool(exclude_st)
            and not warn_types
            and page == 1
            and clamped_size == 20
        )
        now_cn = datetime.now(CN_TZ)
        in_live_auction = (
            now_cn.weekday() < 5
            and now_cn.hour == 9
            and 14 <= now_cn.minute <= 26
            and (not trade_date or trade_date == today_cn().isoformat())
        )
        return await self._request(
            "/api/a-share/special-data/auction-stock-opportunities",
            {
                "date": trade_date,
                "market": market,
                "exclude_st": str(bool(exclude_st)).lower(),
                "warn_types": warn_types,
                "page": page,
                "size": clamped_size,
            },
            trade_date=trade_date,
            archive_type="auction_opp" if (is_default_snapshot and not in_live_auction) else None,
            ttl_override=5 if in_live_auction else None,
            force=force,
        )

    # ------------------------------------------------------------------
    # Anomalies, Skyrocket List, Rank Trend, Notices, Timeline, Flash, Topics
    # ------------------------------------------------------------------
    async def get_anomaly_analysis_list(
        self,
        *,
        tag_codes: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        try:
            res = await self._request(
                "/api/a-share/special-data/anomaly-analysis-list",
                {"tag_codes": tag_codes},
                ttl_override=180,
                force=force,
            )
            data = res.get("data") or {}
            return {**res, "data": {**data, "available": True}}
        except HiThinkFinanceError as exc:
            if exc.api_code == 3002:
                return {
                    "data": {
                        "timestamp": 0,
                        "item": [],
                        "available": False,
                        "notice": "当前非盘中或今日异动快照暂未生成",
                    },
                    "request_id": "",
                    "cache_hit": False,
                }
            raise

    async def get_anomaly_analysis_stock(
        self,
        stock_codes: List[str],
        *,
        force: bool = False,
    ) -> Dict[str, Any]:
        normalized = [to_thscode(c) for c in stock_codes if str(c or "").strip()][:50]
        if not normalized:
            return {"data": {"timestamp": 0, "item": [], "available": True}, "request_id": "", "cache_hit": False}
        try:
            res = await self._request(
                "/api/a-share/special-data/anomaly-analysis-stock",
                {"thscodes": ",".join(normalized)},
                ttl_override=180,
                force=force,
            )
            data = res.get("data") or {}
            return {**res, "data": {**data, "available": True}}
        except HiThinkFinanceError as exc:
            if exc.api_code == 3002:
                return {
                    "data": {
                        "timestamp": 0,
                        "item": [],
                        "available": False,
                        "notice": "当前非盘中或今日个股异动数据暂未生成",
                    },
                    "request_id": "",
                    "cache_hit": False,
                }
            raise

    async def get_skyrocket_list(
        self,
        *,
        period: str = "hour",
        limit: int = 50,
        force: bool = False,
    ) -> Dict[str, Any]:
        if period not in ("hour", "day"):
            period = "hour"
        res = await self._request(
            "/api/a-share/special-data/skyrocket-list",
            {"period": period, "limit": min(max(limit, 1), 100)},
            ttl_override=300,
            force=force,
        )
        data = res.get("data") or {}
        raw_items = data.get("item") or []
        tickers = [from_thscode(item.get("ticker") or item.get("thscode") or "") for item in raw_items]
        quotes: Dict[str, Dict[str, Any]] = {}
        try:
            from app.data_collectors.tencent_api import tencent_api

            valid_codes = [c for c in tickers if len(c) == 6]
            if valid_codes:
                quotes = await tencent_api.get_quotes_batch(valid_codes)
        except Exception as exc:
            logger.debug("Skyrocket live quote enrichment skipped: {}", exc)

        enriched = []
        for item, code in zip(raw_items, tickers):
            q = quotes.get(code) or {}
            raw_heat = item.get("heat")
            try:
                heat_num = float(raw_heat) if raw_heat not in (None, "") else None
            except (TypeError, ValueError):
                heat_num = None
            enriched.append(
                {
                    **item,
                    "ticker": code or item.get("ticker") or "",
                    "heat": heat_num,
                    "price": q.get("price"),
                    "change_pct": q.get("change_pct"),
                    "turnover_rate": q.get("turnover_rate"),
                    "amount_wan": q.get("amount"),
                }
            )
        return {**res, "data": {**data, "item": enriched}}

    async def get_hot_stock_rank_trend(
        self,
        stock_code: str,
        *,
        days: int = 30,
        force: bool = False,
    ) -> Dict[str, Any]:
        thscode = to_thscode(stock_code)
        end_d = today_cn()
        start_d = end_d - timedelta(days=min(max(days, 7), 90))
        return await self._request(
            "/api/a-share/special-data/hot-stock-rank-trend",
            {
                "thscode": thscode,
                "start_date": start_d.isoformat(),
                "end_date": end_d.isoformat(),
            },
            ttl_override=1800,
            force=force,
        )

    async def get_stock_notices(
        self,
        stock_code: str,
        *,
        ctime: str = "0",
        limit: int = 15,
        classify: str = "all",
        force: bool = False,
    ) -> Dict[str, Any]:
        thscode = to_thscode(stock_code)
        res = await self._request(
            "/api/news/notice/list",
            {
                "thscode": thscode,
                "ctime": ctime,
                "limit": min(max(limit, 1), 50),
                "classify": classify or "all",
            },
            ttl_override=900,
            force=force,
        )
        data = res.get("data") or {}
        items = []
        for item in data.get("items") or []:
            risks = detect_notice_risk_keywords(item.get("title", ""))
            items.append({**item, "risk_keywords": risks, "is_risk": bool(risks)})
        return {**res, "data": {**data, "items": items}}

    async def get_notice_detail(
        self,
        seq: str,
        *,
        force: bool = False,
    ) -> Dict[str, Any]:
        clean_seq = str(seq or "").strip()
        if not clean_seq:
            raise HiThinkFinanceError("公告 seq 不能为空", status_code=400)
        return await self._request(
            "/api/news/notice/detail",
            {"seq": clean_seq},
            ttl_override=21600,
            force=force,
        )

    async def get_stock_timeline_news(
        self,
        stock_code: str,
        *,
        offset: str = "first",
        size: int = 15,
        force: bool = False,
    ) -> Dict[str, Any]:
        thscode = to_thscode(stock_code)
        return await self._request(
            "/api/news/stock/timeline-list",
            {"thscode": thscode, "offset": offset or "first", "size": min(max(size, 1), 50)},
            ttl_override=600,
            force=force,
        )

    async def get_news_flash(
        self,
        *,
        tag_id: int = 21103,
        seq: str = "0",
        force: bool = False,
    ) -> Dict[str, Any]:
        return await self._request(
            "/api/news/flash/list",
            {"tag_id": tag_id, "seq": seq or "0"},
            ttl_override=180,
            force=force,
        )

    async def get_hot_topics(
        self,
        *,
        limit: int = 10,
        important_only: bool = False,
        force: bool = False,
    ) -> Dict[str, Any]:
        return await self._request(
            "/api/news/topic/hot-list",
            {
                "limit": min(max(limit, 1), 20),
                "important_only": str(bool(important_only)).lower(),
            },
            ttl_override=600,
            force=force,
        )

    # ------------------------------------------------------------------
    # Stock Profile, Auction, Valuation, Abnormal Monitor, Financials & Flow
    # ------------------------------------------------------------------
    async def get_price_snapshot(self, stock_code: str, *, force: bool = False) -> Dict[str, Any]:
        thscode = to_thscode(stock_code)
        res = await self._request(
            "/api/a-share/prices/snapshot",
            {"thscodes": thscode},
            ttl_override=60,
            force=force,
        )
        items = (res.get("data") or {}).get("item") or []
        return {**res, "item": items[0] if items else None}

    async def get_auction_snapshot(
        self,
        stock_code: str,
        *,
        stage: str = "final",
        force: bool = False,
    ) -> Dict[str, Any]:
        thscode = to_thscode(stock_code)
        res = await self._request(
            "/api/a-share/auction/snapshot",
            {"thscodes": thscode, "stage": stage},
            ttl_override=180,
            force=force,
        )
        data = res.get("data") or {}
        items = data.get("item") or []
        return {
            **res,
            "item": items[0] if items else None,
            "auction_phase": data.get("auction_phase"),
            "data_status": data.get("data_status"),
        }

    async def get_auction_snapshots_batch(
        self,
        stock_codes: List[str],
        *,
        stage: str = "final",
        force: bool = False,
    ) -> Dict[str, Dict[str, Any]]:
        """Batch fetch HiThink auction snapshots (up to 100 stocks per API call)."""
        unique_ths: List[str] = []
        seen = set()
        for code in stock_codes:
            ths = to_thscode(code)
            if ths and "." in ths and ths not in seen:
                seen.add(ths)
                unique_ths.append(ths)
        if not unique_ths:
            return {}

        chunks = [unique_ths[i : i + 100] for i in range(0, len(unique_ths), 100)]

        async def _fetch_chunk(chunk: List[str]) -> List[Dict[str, Any]]:
            try:
                res = await self._request(
                    "/api/a-share/auction/snapshot",
                    {"thscodes": ",".join(chunk), "stage": stage},
                    ttl_override=4 if stage == "live" else 300,
                    force=force,
                )
                return list((res.get("data") or {}).get("item") or [])
            except Exception as exc:
                logger.debug("Batch auction snapshot chunk skipped: {}", exc)
                return []

        results = await asyncio.gather(*[_fetch_chunk(c) for c in chunks], return_exceptions=True)
        out: Dict[str, Dict[str, Any]] = {}
        for batch in results:
            if not isinstance(batch, list):
                continue
            for item in batch:
                six = from_thscode(item.get("ticker") or item.get("thscode") or "")
                if len(six) == 6:
                    out[six] = item
        return out

    async def get_short_term_benchmark(
        self,
        *,
        trade_date: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Fetch HiThink short-term sentiment benchmark auction list."""
        try:
            return await self._request(
                "/api/a-share/auction/short-term-benchmark",
                {"date": trade_date},
                trade_date=trade_date,
                ttl_override=300,
                force=force,
            )
        except HiThinkFinanceError as exc:
            if exc.api_code == 3002:
                return {"data": {"date": trade_date or "", "item": []}, "request_id": "", "cache_hit": False}
            raise

    async def get_auction_opportunity_dates(self, *, force: bool = False) -> List[str]:
        """Fetch available auction-opportunity trade dates in descending order."""
        try:
            res = await self._request(
                "/api/a-share/special-data/auction-opportunity-dates",
                {},
                ttl_override=1800,
                force=force,
            )
            dates = list((res.get("data") or {}).get("dates") or [])
            dates.sort(reverse=True)
            return dates
        except Exception as exc:
            logger.debug("get_auction_opportunity_dates skipped: {}", exc)
            return []

    async def get_valuation_snapshot(self, stock_code: str, *, force: bool = False) -> Dict[str, Any]:
        thscode = to_thscode(stock_code)
        res = await self._request(
            "/api/a-share/valuations/snapshot",
            {"thscodes": thscode},
            ttl_override=3600,
            force=force,
        )
        items = (res.get("data") or {}).get("item") or []
        return {**res, "item": items[0] if items else None}

    async def get_abnormal_monitor_list(
        self,
        *,
        state: str = "current",
        size: int = 30,
        force: bool = False,
    ) -> Dict[str, Any]:
        return await self._request(
            "/api/a-share/special-data/abnormal-monitor-list",
            {"state": state, "page": 1, "size": min(max(size, 1), 30)},
            ttl_override=1800,
            force=force,
        )

    async def _get_stock_lhb_archive_marks(self, stock_code: str, limit_days: int = 30) -> List[Dict[str, Any]]:
        """Read historical LHB appearances for this stock from local SQLite archive (0 API calls)."""
        six = from_thscode(stock_code)
        if len(six) != 6:
            return []
        try:
            from app.database import async_session_maker
            from app.models.hithink_archive import HiThinkDailyArchive

            async with async_session_maker() as session:
                stmt = (
                    select(HiThinkDailyArchive)
                    .where(HiThinkDailyArchive.archive_type == "lhb_all")
                    .order_by(desc(HiThinkDailyArchive.trade_date))
                    .limit(limit_days)
                )
                rows = (await session.execute(stmt)).scalars().all()
                marks: List[Dict[str, Any]] = []
                for row in rows:
                    payload = row.payload_json if isinstance(row.payload_json, dict) else {}
                    for item in payload.get("stock_items") or []:
                        if from_thscode(item.get("ticker") or item.get("thscode") or "") == six:
                            marks.append({
                                "trade_date": row.trade_date,
                                "net_value": item.get("net_value"),
                                "org_net_value": item.get("org_net_value"),
                                "hot_money_net_value": item.get("hot_money_net_value"),
                                "buy_value": item.get("buy_value"),
                                "sell_value": item.get("sell_value"),
                                "reason": item.get("limit_reason") or "",
                            })
                            break
                return marks
        except Exception as exc:
            logger.debug("LHB archive marks read skipped ({}): {}", six, exc)
            return []

    async def get_stock_profile_bundle(self, stock_code: str, *, force: bool = False) -> Dict[str, Any]:
        """Fast StockDetail Hero/Auction/Valuation/Abnormal/LHB-marks bundle."""
        thscode = to_thscode(stock_code)
        six = from_thscode(thscode)

        tasks = {
            "price": self.get_price_snapshot(thscode, force=force),
            "auction": self.get_auction_snapshot(thscode, force=force),
            "valuation": self.get_valuation_snapshot(thscode, force=force),
            "abnormal_cur": self.get_abnormal_monitor_list(state="current", size=30, force=False),
            "abnormal_hist": self.get_abnormal_monitor_list(state="history", size=30, force=False),
            "lhb_marks": self._get_stock_lhb_archive_marks(six, limit_days=30),
        }
        keys = list(tasks.keys())
        raw_results = await asyncio.gather(*tasks.values(), return_exceptions=True)

        out: Dict[str, Any] = {
            "stock_code": six,
            "thscode": thscode,
            "price": None,
            "auction": None,
            "valuation": None,
            "abnormal_current": [],
            "abnormal_history": [],
            "lhb_marks": [],
            "errors": {},
        }

        for key, res in zip(keys, raw_results):
            if isinstance(res, Exception):
                out["errors"][key] = str(res)
                continue
            if key == "price":
                out["price"] = res.get("item")
            elif key == "auction":
                item = res.get("item")
                if item:
                    out["auction"] = {
                        **item,
                        "auction_phase": res.get("auction_phase"),
                        "data_status": res.get("data_status"),
                    }
            elif key == "valuation":
                out["valuation"] = res.get("item")
            elif key == "abnormal_cur":
                items = (res.get("data") or {}).get("item") or []
                out["abnormal_current"] = [x for x in items if from_thscode(x.get("thscode") or "") == six]
            elif key == "abnormal_hist":
                items = (res.get("data") or {}).get("item") or []
                out["abnormal_history"] = [x for x in items if from_thscode(x.get("thscode") or "") == six]
            elif key == "lhb_marks":
                out["lhb_marks"] = res or []

        return out

    async def get_stock_financials_bundle(
        self,
        stock_code: str,
        *,
        period: str = "quarterly",
        force: bool = False,
    ) -> Dict[str, Any]:
        """On-demand valuation + income statement trend + latest financial indicators (24h cached)."""
        thscode = to_thscode(stock_code)
        if period not in ("quarterly", "annual"):
            period = "quarterly"

        income_task = self._request(
            "/api/a-share/financials/income-statements",
            {"thscode": thscode, "period": period, "limit": 8},
            ttl_override=86400,
            force=force,
        )
        val_task = self.get_valuation_snapshot(thscode, force=force)
        income_res, val_res = await asyncio.gather(income_task, val_task, return_exceptions=True)

        income_items: List[Dict[str, Any]] = []
        errors: Dict[str, str] = {}
        if isinstance(income_res, Exception):
            errors["income"] = str(income_res)
        else:
            income_items = list((income_res.get("data") or {}).get("item") or [])

        valuation = None
        if isinstance(val_res, Exception):
            errors["valuation"] = str(val_res)
        else:
            valuation = val_res.get("item")

        # Derive latest report period (e.g. "2026-3") from income statements
        report_candidates: List[str] = []
        if income_items:
            latest = income_items[0]
            fy = latest.get("fiscal_year")
            fp = str(latest.get("fiscal_period") or "").upper()
            q_map = {"Q1": "1", "Q2": "2", "Q3": "3", "Q4": "4", "FY": "4"}
            if fy and fp in q_map:
                report_candidates.append(f"{fy}-{q_map[fp]}")
        yr = today_cn().year
        for fallback in (f"{yr}-3", f"{yr}-2", f"{yr}-1", f"{yr - 1}-4"):
            if fallback not in report_candidates:
                report_candidates.append(fallback)

        indicators_data: Optional[Dict[str, Any]] = None
        used_report = ""
        for rep in report_candidates[:2]:
            try:
                ind_res = await self._request(
                    "/api/a-share/financials/indicators",
                    {"thscode": thscode, "report": rep},
                    ttl_override=86400,
                    force=force,
                )
                d = ind_res.get("data") or {}
                abilities = d.get("abilities") or []
                has_any_val = any(
                    ind.get("value") is not None
                    for ab in abilities
                    for ind in (ab.get("indicators") or [])
                )
                if has_any_val:
                    indicators_data = d
                    used_report = rep
                    break
            except Exception as exc:
                errors[f"indicators_{rep}"] = str(exc)

        flat_ind: Dict[str, Optional[float]] = {}
        if indicators_data:
            for ab in indicators_data.get("abilities") or []:
                for ind in ab.get("indicators") or []:
                    idx_id = str(ind.get("index_id") or "")
                    val = ind.get("value")
                    if idx_id and val not in (None, ""):
                        try:
                            flat_ind[idx_id] = float(val)
                        except (TypeError, ValueError):
                            pass

        def _pick_ind(*keys: str) -> Optional[float]:
            for k in keys:
                if k in flat_ind:
                    return flat_ind[k]
            return None

        highlights = {
            "report": used_report,
            "revenue_yoy": _pick_ind("calculate_operating_income_yoy_growth_ratio", "operating_income_yoy_growth_ratio"),
            "net_profit_yoy": _pick_ind("calculate_parent_holder_net_profit_yoy_growth_ratio", "net_profit_yoy_growth_ratio"),
            "operating_profit_yoy": _pick_ind("calculate_operating_profit_yoy_growth_ratio", "operating_profit_yoy_growth_ratio"),
            "gross_margin": _pick_ind("sale_gross_margin"),
            "net_margin": _pick_ind("sale_net_interest_ratio"),
            "roe": _pick_ind("index_deduct_weighted_avg_roe", "index_weighted_avg_roe"),
            "debt_ratio": _pick_ind("assets_debt_ratio"),
            "current_ratio": _pick_ind("current_ratio"),
        }

        # Chronological ascending for charting
        trend = []
        for row in reversed(income_items):
            fy = row.get("fiscal_year")
            fp = row.get("fiscal_period") or ""
            trend.append({
                "label": f"{fy}{fp}",
                "fiscal_year": fy,
                "fiscal_period": fp,
                "operating_income": row.get("operating_income"),
                "parent_net_profit": row.get("parent_holder_net_profit") if row.get("parent_holder_net_profit") is not None else row.get("net_profit"),
                "net_profit": row.get("net_profit"),
                "basic_eps": row.get("basic_eps"),
                "rd_expenses": row.get("research_and_development_expenses"),
            })

        return {
            "stock_code": from_thscode(thscode),
            "thscode": thscode,
            "period": period,
            "valuation": valuation,
            "highlights": highlights,
            "income_trend": trend,
            "abilities": (indicators_data or {}).get("abilities") or [],
            "errors": errors,
        }

    async def get_stock_capital_flow(self, stock_code: str, *, days: int = 15) -> Dict[str, Any]:
        """Fetch individual stock daily main/super-large/large/small capital flow (Sina primary + Eastmoney fallback)."""
        six = from_thscode(stock_code)
        if len(six) != 6:
            return {"stock_code": six, "items": [], "summary": {}}

        clamped_days = min(max(days, 5), 30)
        cache_key = f"stock_fflow|{six}|{clamped_days}"
        now_ts = time.monotonic()
        if cache_key in self._cache:
            expires_at, cached = self._cache[cache_key]
            if now_ts < expires_at:
                return cached

        import json as _json
        import urllib.parse
        import urllib.request

        if six.startswith(("6", "9")):
            sina_sym = f"sh{six}"
        elif six.startswith(("4", "8", "92")):
            sina_sym = f"bj{six}"
        else:
            sina_sym = f"sz{six}"

        sina_url = (
            "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
            f"MoneyFlow.ssl_qsfx_lscjfb?page=1&num={clamped_days}&sort=opendate&asc=0&daima={sina_sym}"
        )

        def _fetch_sina() -> List[Dict[str, Any]]:
            req = urllib.request.Request(
                sina_url,
                headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn/"},
            )
            with urllib.request.urlopen(req, timeout=8) as resp:
                rows = _json.loads(resp.read().decode("utf-8"))
            if not isinstance(rows, list):
                return []
            parsed: List[Dict[str, Any]] = []
            for r in reversed(rows):
                try:
                    r0_net = float(r.get("r0_net") or 0)
                    r1_net = float(r.get("r1_net") or 0)
                    r2_net = float(r.get("r2_net") or 0)
                    r3_net = float(r.get("r3_net") or 0)
                    main_net = r0_net + r1_net
                    total_amt = sum(float(r.get(k) or 0) for k in ("r0", "r1", "r2", "r3"))
                    pct_base = total_amt if total_amt > 0 else 1.0
                    parsed.append({
                        "date": str(r.get("opendate") or ""),
                        "main_net": round(main_net, 2),
                        "super_large_net": round(r0_net, 2),
                        "large_net": round(r1_net, 2),
                        "medium_net": round(r2_net, 2),
                        "small_net": round(r3_net, 2),
                        "main_pct": round((main_net / pct_base) * 100, 2),
                        "super_large_pct": round((r0_net / pct_base) * 100, 2),
                        "large_pct": round((r1_net / pct_base) * 100, 2),
                        "medium_pct": round((r2_net / pct_base) * 100, 2),
                        "small_pct": round((r3_net / pct_base) * 100, 2),
                        "close": float(r.get("trade") or 0),
                        "change_pct": round(float(r.get("changeratio") or 0) * 100, 2),
                    })
                except (TypeError, ValueError):
                    continue
            return parsed

        def _fetch_eastmoney() -> List[Dict[str, Any]]:
            prefix = "1" if six.startswith(("6", "9")) else "0"
            query = urllib.parse.urlencode({
                "lmt": str(clamped_days),
                "klt": "101",
                "secid": f"{prefix}.{six}",
                "fields1": "f1,f2,f3,f7",
                "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63",
            })
            req = urllib.request.Request(
                f"https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get?{query}",
                headers={"User-Agent": "Mozilla/5.0"},
            )
            with urllib.request.urlopen(req, timeout=8) as resp:
                payload = _json.loads(resp.read().decode("utf-8"))
            klines = (payload.get("data") or {}).get("klines") or []
            parsed: List[Dict[str, Any]] = []
            for line in klines:
                parts = str(line).split(",")
                if len(parts) < 13:
                    continue
                try:
                    parsed.append({
                        "date": parts[0],
                        "main_net": float(parts[1]),
                        "small_net": float(parts[2]),
                        "medium_net": float(parts[3]),
                        "large_net": float(parts[4]),
                        "super_large_net": float(parts[5]),
                        "main_pct": float(parts[6]),
                        "small_pct": float(parts[7]),
                        "medium_pct": float(parts[8]),
                        "large_pct": float(parts[9]),
                        "super_large_pct": float(parts[10]),
                        "close": float(parts[11]),
                        "change_pct": float(parts[12]),
                    })
                except (TypeError, ValueError):
                    continue
            return parsed

        items: List[Dict[str, Any]] = []
        last_err = None
        for fetcher in (_fetch_sina, _fetch_eastmoney):
            try:
                items = await asyncio.to_thread(fetcher)
                if items:
                    break
            except Exception as exc:
                last_err = str(exc)

        if not items:
            logger.debug("Capital flow fetch empty ({}): {}", six, last_err)
            return {"stock_code": six, "items": [], "summary": {}, "error": last_err or ""}

        latest = items[-1]
        sum_5d = sum(x["main_net"] for x in items[-5:])
        sum_10d = sum(x["main_net"] for x in items[-10:])
        result = {
            "stock_code": six,
            "items": items,
            "summary": {
                "latest": latest,
                "sum_5d_main": round(sum_5d, 2),
                "sum_10d_main": round(sum_10d, 2),
            },
        }
        self._put_memory_cache(cache_key, result, 180)
        return result

    # ------------------------------------------------------------------
    # Aggregated / Cross-Module Helpers
    # ------------------------------------------------------------------
    async def get_stock_intel_bundle(
        self,
        stock_code: str,
        *,
        trade_date: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Fetch 5-in-1 stock intelligence concurrently with per-source graceful fallback."""
        thscode = to_thscode(stock_code)
        tasks = {
            "anomalies": self.get_anomaly_analysis_stock([thscode], force=force),
            "notices": self.get_stock_notices(thscode, limit=15, force=force),
            "timeline": self.get_stock_timeline_news(thscode, size=15, force=force),
            "rank_trend": self.get_hot_stock_rank_trend(thscode, days=30, force=force),
            "institution": self.get_stock_institution_detail(thscode, trade_date=trade_date, force=force),
        }
        keys = list(tasks.keys())
        raw_results = await asyncio.gather(*tasks.values(), return_exceptions=True)

        bundle: Dict[str, Any] = {
            "stock_code": from_thscode(thscode),
            "thscode": thscode,
            "anomalies": [],
            "anomalies_available": True,
            "notices": [],
            "timeline": [],
            "rank_trend": [],
            "institution": None,
            "errors": {},
        }

        for key, res in zip(keys, raw_results):
            if isinstance(res, Exception):
                bundle["errors"][key] = str(res)
                continue
            data = res.get("data") or {}
            if key == "anomalies":
                bundle["anomalies"] = data.get("item") or []
                bundle["anomalies_available"] = bool(data.get("available", True))
            elif key == "notices":
                bundle["notices"] = data.get("items") or []
            elif key == "timeline":
                bundle["timeline"] = data.get("items") or []
            elif key == "rank_trend":
                bundle["rank_trend"] = data.get("item") or []
            elif key == "institution":
                bundle["institution"] = data

        return bundle

    async def scan_watchlist_notices(
        self,
        stock_codes: List[str],
        *,
        days: int = 3,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Scan up to 20 watchlisted stocks for recent risk announcements."""
        clean_codes: List[str] = []
        seen = set()
        for code in stock_codes:
            six = from_thscode(code)
            if len(six) == 6 and six not in seen:
                seen.add(six)
                clean_codes.append(six)
            if len(clean_codes) >= 20:
                break

        if not clean_codes:
            return {"scanned_count": 0, "risk_count": 0, "risk_items": [], "recent_items": [], "errors": {}}

        cutoff_date = (today_cn() - timedelta(days=max(days, 1))).isoformat()
        sem = asyncio.Semaphore(5)

        async def _scan_one(code: str):
            async with sem:
                return code, await self.get_stock_notices(code, limit=8, force=force)

        results = await asyncio.gather(*[_scan_one(c) for c in clean_codes], return_exceptions=True)
        risk_items: List[Dict[str, Any]] = []
        recent_items: List[Dict[str, Any]] = []
        errors: Dict[str, str] = {}

        for idx, res in enumerate(results):
            code = clean_codes[idx]
            if isinstance(res, Exception):
                errors[code] = str(res)
                continue
            _, payload = res
            for item in (payload.get("data") or {}).get("items") or []:
                notice_date = str(item.get("date") or "")[:10]
                if notice_date and notice_date < cutoff_date:
                    continue
                enriched = {
                    "stock_code": code,
                    "thscode": to_thscode(code),
                    "seq": item.get("seq") or "",
                    "title": item.get("title") or "",
                    "date": notice_date,
                    "time": item.get("time") or "",
                    "pc_url": item.get("pc_url") or "",
                    "type": item.get("type") or "",
                    "risk_keywords": item.get("risk_keywords") or [],
                    "is_risk": bool(item.get("is_risk")),
                }
                recent_items.append(enriched)
                if enriched["is_risk"]:
                    risk_items.append(enriched)

        risk_items.sort(key=lambda x: (x.get("date") or "", x.get("time") or ""), reverse=True)
        recent_items.sort(key=lambda x: (x.get("date") or "", x.get("time") or ""), reverse=True)
        return {
            "scanned_count": len(clean_codes),
            "days": days,
            "risk_count": len(risk_items),
            "risk_items": risk_items[:50],
            "recent_items": recent_items[:80],
            "errors": errors,
        }

    async def get_signals_map(self, *, trade_date: Optional[str] = None) -> Dict[str, Any]:
        """Lightweight cached lookup map of Dragon-Tiger & Auction badges for LimitUpList / Watchlist."""
        if not self.is_configured():
            return {"configured": False, "trade_date": trade_date or "", "lhb_map": {}, "auction_map": {}}

        lhb_data: Dict[str, Any] = {}
        auction_data: Dict[str, Any] = {}

        try:
            lhb_res = await self.get_dragon_tiger_list(board_type="all", trade_date=trade_date)
            lhb_data = lhb_res.get("data") or {}
        except Exception as exc:
            logger.debug("signals_map lhb load failed: {}", exc)

        try:
            auc_res = await self.get_auction_opportunities(trade_date=trade_date, size=20)
            auction_data = auc_res.get("data") or {}
        except Exception as exc:
            logger.debug("signals_map auction load failed: {}", exc)

        lhb_map: Dict[str, Dict[str, Any]] = {}
        for item in lhb_data.get("stock_items") or []:
            code = from_thscode(item.get("ticker") or item.get("thscode") or "")
            if len(code) != 6:
                continue
            org_net = float(item.get("org_net_value") or 0)
            hm_net = float(item.get("hot_money_net_value") or 0)
            net_val = float(item.get("net_value") or 0)
            if code not in lhb_map:
                lhb_map[code] = {
                    "net_value": net_val,
                    "org_net_value": org_net,
                    "hot_money_net_value": hm_net,
                    "reason": item.get("reason") or "",
                }
            else:
                prev = lhb_map[code]
                if abs(org_net) > abs(prev["org_net_value"]):
                    prev["org_net_value"] = org_net
                if abs(hm_net) > abs(prev["hot_money_net_value"]):
                    prev["hot_money_net_value"] = hm_net
                if abs(net_val) > abs(prev["net_value"]):
                    prev["net_value"] = net_val

        for code, info in lhb_map.items():
            tags = []
            if info["org_net_value"] > 0:
                tags.append("机构买")
            elif info["org_net_value"] < 0:
                tags.append("机构卖")
            if info["hot_money_net_value"] > 0:
                tags.append("游资买")
            elif info["hot_money_net_value"] < 0:
                tags.append("游资卖")
            info["tag"] = "+".join(tags) if tags else "龙虎榜"

        auction_map: Dict[str, Dict[str, Any]] = {}
        for item in auction_data.get("item") or []:
            code = from_thscode(item.get("ticker") or item.get("thscode") or "")
            if len(code) != 6:
                continue
            if code not in auction_map:
                auction_map[code] = {
                    "warn_name": item.get("warn_name") or item.get("warn_type") or "竞价异动",
                    "bid_change_ratio": item.get("bid_change_ratio"),
                    "bid_amount": item.get("bid_amount"),
                    "matched_count": int(item.get("matched_warn_count") or 1),
                }

        resolved_date = str(lhb_data.get("trade_date") or auction_data.get("trade_date") or trade_date or "")
        return {
            "configured": True,
            "trade_date": resolved_date,
            "lhb_map": lhb_map,
            "auction_map": auction_map,
        }

    async def get_watchlist_pulse(
        self,
        watchlist_items: List[Dict[str, str]],
    ) -> Dict[str, Any]:
        """Cross-check watchlisted stocks against LHB, Auction Opportunities, and Intraday Anomalies."""
        if not watchlist_items or not self.is_configured():
            return {
                "configured": self.is_configured(),
                "watchlist_count": len(watchlist_items),
                "trade_date": "",
                "lhb_hits": [],
                "auction_hits": [],
                "anomalies": [],
                "anomalies_available": True,
                "badge_count": 0,
            }

        code_to_name = {
            from_thscode(item.get("stock_code", "")): item.get("stock_name", "")
            for item in watchlist_items
            if len(from_thscode(item.get("stock_code", ""))) == 6
        }
        codes = list(code_to_name.keys())[:50]

        signals = await self.get_signals_map()
        lhb_map = signals.get("lhb_map") or {}
        auction_map = signals.get("auction_map") or {}

        lhb_hits = []
        auction_hits = []
        for code in codes:
            if code in lhb_map:
                lhb_hits.append({
                    "stock_code": code,
                    "stock_name": code_to_name.get(code, ""),
                    **lhb_map[code],
                })
            if code in auction_map:
                auction_hits.append({
                    "stock_code": code,
                    "stock_name": code_to_name.get(code, ""),
                    **auction_map[code],
                })

        anomalies: List[Dict[str, Any]] = []
        anomalies_available = True
        try:
            ano_res = await self.get_anomaly_analysis_stock(codes)
            ano_data = ano_res.get("data") or {}
            anomalies = ano_data.get("item") or []
            anomalies_available = bool(ano_data.get("available", True))
        except Exception as exc:
            logger.debug("watchlist pulse anomalies skipped: {}", exc)

        hit_codes = (
            {x["stock_code"] for x in lhb_hits}
            | {x["stock_code"] for x in auction_hits}
            | {from_thscode(x.get("thscode", "")) for x in anomalies}
        )

        return {
            "configured": True,
            "watchlist_count": len(codes),
            "trade_date": signals.get("trade_date") or "",
            "lhb_hits": lhb_hits,
            "auction_hits": auction_hits,
            "anomalies": anomalies,
            "anomalies_available": anomalies_available,
            "badge_count": len(hit_codes),
        }

    async def archive_daily_checkpoints(
        self,
        *,
        trade_date: Optional[str] = None,
        include_auction: bool = True,
        include_lhb: bool = True,
        include_limit_stats: bool = True,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Fetch and persist key daily HiThink checkpoints to SQLite."""
        if not self.is_configured():
            return {"configured": False, "archived": [], "errors": {"config": "HITHINK_FINANCE_API_KEY not set"}}

        archived: List[Dict[str, str]] = []
        errors: Dict[str, str] = {}

        jobs: List[Tuple[str, Any]] = []
        if include_limit_stats:
            jobs.append(("limit_stats", self.get_limit_up_statistics(trade_date=trade_date, force=force)))
        if include_auction:
            jobs.append(("auction_opp", self.get_auction_opportunities(trade_date=trade_date, size=20, force=force)))
        if include_lhb:
            for bt in ("all", "org", "hot_money"):
                jobs.append((f"lhb_{bt}", self.get_dragon_tiger_list(board_type=bt, trade_date=trade_date, force=force)))

        for name, coro in jobs:
            try:
                res = await coro
                data = res.get("data") or {}
                d_str = str(data.get("trade_date") or trade_date or today_cn().isoformat())
                await self._write_db_archive(name, d_str, data)
                archived.append({"archive_type": name, "trade_date": d_str})
            except Exception as exc:
                errors[name] = str(exc)

        return {
            "configured": True,
            "archived": archived,
            "errors": errors,
            "telemetry": self.get_telemetry(),
        }


hithink_finance_service = HiThinkFinanceService()
