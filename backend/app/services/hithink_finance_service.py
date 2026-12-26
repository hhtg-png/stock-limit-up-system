"""Client and quota-saving cache for HiThink official Financial-API (fuyao.aicubes.cn)."""
from __future__ import annotations

import asyncio
import time
from datetime import date
from typing import Any, Dict, Optional, Tuple

import httpx
from loguru import logger

from app.config import settings
from app.utils.time_utils import today_cn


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


class HiThinkFinanceService:
    """Quota-conscious async client for HiThink Financial-API with tiered in-memory caching."""

    def __init__(
        self,
        *,
        live_ttl_seconds: int = 600,
        history_ttl_seconds: int = 21600,
        max_cache_entries: int = 256,
    ):
        self.live_ttl_seconds = live_ttl_seconds
        self.history_ttl_seconds = history_ttl_seconds
        self.max_cache_entries = max_cache_entries
        self._cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._lock = asyncio.Lock()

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

    def _ttl_for_date(self, trade_date: Optional[str]) -> int:
        if not trade_date:
            return self.live_ttl_seconds
        try:
            parsed = date.fromisoformat(trade_date)
            if parsed < today_cn():
                return self.history_ttl_seconds
        except ValueError:
            pass
        return self.live_ttl_seconds

    async def _request(
        self,
        path: str,
        params: Dict[str, Any],
        *,
        trade_date: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        clean_params = {k: v for k, v in params.items() if v is not None and v != ""}
        cache_key = f"{path}|{sorted(clean_params.items())}"
        now_ts = time.monotonic()

        if not force and cache_key in self._cache:
            expires_at, cached = self._cache[cache_key]
            if now_ts < expires_at:
                return {**cached, "cache_hit": True}

        async with self._lock:
            now_ts = time.monotonic()
            if not force and cache_key in self._cache:
                expires_at, cached = self._cache[cache_key]
                if now_ts < expires_at:
                    return {**cached, "cache_hit": True}

            api_key = self._get_api_key()
            base_url = (settings.HITHINK_FINANCE_BASE_URL or "https://fuyao.aicubes.cn").rstrip("/")
            url = f"{base_url}{path}"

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
                raise HiThinkFinanceError("同花顺官方接口请求超时，请稍后重试", status_code=504) from exc
            except Exception as exc:
                raise HiThinkFinanceError(f"同花顺官方接口网络异常: {exc}", status_code=502) from exc

            if resp.status_code == 429:
                raise HiThinkFinanceError(
                    "同花顺官方接口触发频率或日额度限制，请稍后再试",
                    status_code=429,
                )
            if resp.status_code in (401, 403):
                raise HiThinkFinanceError(
                    "同花顺 API Key 无效或已失效，请检查 HITHINK_FINANCE_API_KEY",
                    status_code=502,
                )

            try:
                payload = resp.json()
            except Exception as exc:
                raise HiThinkFinanceError(
                    f"同花顺官方接口返回非 JSON 响应 (HTTP {resp.status_code})",
                    status_code=502,
                ) from exc

            api_code = payload.get("code")
            if resp.status_code != 200 or api_code != 0:
                msg = str(payload.get("message") or f"HTTP {resp.status_code}")
                http_status = 400 if api_code in (1002, 1003) else 502
                logger.warning("HiThink API error on {} ({}): code={} msg={}", path, clean_params, api_code, msg)
                raise HiThinkFinanceError(msg, status_code=http_status, api_code=api_code)

            data = payload.get("data") or {}
            resolved_date = str(data.get("trade_date") or trade_date or "")
            ttl = self._ttl_for_date(resolved_date)

            result = {
                "data": data,
                "request_id": payload.get("request_id") or "",
                "cache_hit": False,
            }

            if len(self._cache) >= self.max_cache_entries:
                oldest_key = min(self._cache.items(), key=lambda kv: kv[1][0])[0]
                self._cache.pop(oldest_key, None)
            self._cache[cache_key] = (time.monotonic() + ttl, result)
            return result

    async def get_dragon_tiger_list(
        self,
        *,
        board_type: str = "all",
        trade_date: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        if board_type not in ("all", "org", "hot_money"):
            raise HiThinkFinanceError("board_type 仅支持 all / org / hot_money", status_code=400)
        return await self._request(
            "/api/a-share/special-data/dragon-tiger-list",
            {"board_type": board_type, "date": trade_date},
            trade_date=trade_date,
            force=force,
        )

    async def get_stock_institution_detail(
        self,
        stock_code: str,
        *,
        trade_date: Optional[str] = None,
        range_days: Optional[int] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        thscode = to_thscode(stock_code)
        return await self._request(
            "/api/a-share/special-data/dragon-tiger-stock-institution",
            {"thscode": thscode, "date": trade_date, "range_days": range_days},
            trade_date=trade_date,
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
        return await self._request(
            "/api/a-share/special-data/auction-stock-opportunities",
            {
                "date": trade_date,
                "market": market,
                "exclude_st": str(bool(exclude_st)).lower(),
                "warn_types": warn_types,
                "page": page,
                "size": min(max(size, 1), 20),
            },
            trade_date=trade_date,
            force=force,
        )


hithink_finance_service = HiThinkFinanceService()
