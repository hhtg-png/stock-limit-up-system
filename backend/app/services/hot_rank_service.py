"""Multi-source A-share hot rank aggregation service (THS 1h/24h, Eastmoney, Xueqiu, THS Concepts)."""
from __future__ import annotations

import asyncio
import math
import statistics
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import httpx
from loguru import logger

from app.data_collectors.tencent_api import tencent_api
from app.utils.time_utils import now_cn

THS_1H_URL = "https://dq.10jqka.com.cn/fuyao/hot_list_data/out/hot_list/v1/stock?stock_type=a&type=hour&list_type=normal"
THS_24H_URL = "https://dq.10jqka.com.cn/fuyao/hot_list_data/out/hot_list/v1/stock?stock_type=a&type=day&list_type=normal"
THS_CONCEPT_URL = "https://dq.10jqka.com.cn/fuyao/hot_list_data/out/hot_list/v1/plate?type=concept"
EM_HOT_URL = "https://emappdata.eastmoney.com/stockrank/getAllCurrentList"
XUEQIU_HOME_URL = "https://xueqiu.com/"
XUEQIU_HOT_URL = "https://stock.xueqiu.com/v5/stock/hot_stock/list.json?size=20&_type=10&type=10"

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
}

SOURCE_META: List[Tuple[str, str, float]] = [
    ("ths_1h", "同花顺人气·1小时", 0.10),
    ("ths_24h", "同花顺人气·24小时", 0.40),
    ("eastmoney", "东方财富人气榜", 0.40),
    ("xueqiu", "雪球热股榜", 0.10),
]


def _normalize_code(raw: Any) -> str:
    text = str(raw or "").strip().upper()
    for prefix in ("SH", "SZ", "BJ"):
        if text.startswith(prefix) and len(text) == 8 and text[2:].isdigit():
            return text[2:]
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) == 6:
        return digits
    return text


def _safe_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        num = float(val)
        return num if math.isfinite(num) else None
    except (TypeError, ValueError):
        return None


def _safe_int(val: Any) -> Optional[int]:
    if val is None or val == "":
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


def _limit_threshold(code: str) -> float:
    if code.startswith(("300", "301", "688", "689")):
        return 19.5
    if code.startswith(("4", "8", "92")):
        return 29.5
    return 9.8


def aggregate_hot_rank_snapshot(
    source_rows: Dict[str, List[Dict[str, Any]]],
    concepts: List[Dict[str, Any]],
    source_status: Dict[str, Dict[str, Any]],
    generated_at: Optional[str] = None,
) -> Dict[str, Any]:
    """Pure aggregation function for multi-source hot rank data (easy to unit test)."""
    stock_map: Dict[str, Dict[str, Any]] = {}
    default_board_size = {"ths_1h": 100, "ths_24h": 100, "eastmoney": 100, "xueqiu": 20}
    source_sizes: Dict[str, int] = {}
    for key, _, _ in SOURCE_META:
        rows = source_rows.get(key) or []
        max_rank = max((_safe_int(r.get("rank")) or 0 for r in rows), default=0)
        source_sizes[key] = max(len(rows), max_rank, default_board_size.get(key, 100))

    for source_key, _label, _weight in SOURCE_META:
        for row in source_rows.get(source_key) or []:
            code = _normalize_code(row.get("code"))
            if not code or len(code) != 6:
                continue
            rank = _safe_int(row.get("rank"))
            if not rank or rank <= 0:
                continue

            entry = stock_map.get(code)
            if entry is None:
                entry = {
                    "code": code,
                    "name": str(row.get("name") or "").strip(),
                    "concepts": [],
                    "popularity_tag": "",
                    "sources": {},
                    "_change_pcts": [],
                }
                stock_map[code] = entry

            if not entry["name"] and row.get("name"):
                entry["name"] = str(row["name"]).strip()

            if row.get("popularity_tag") and not entry["popularity_tag"]:
                entry["popularity_tag"] = str(row["popularity_tag"]).strip()

            for c in row.get("concepts") or []:
                c_str = str(c).strip()
                if c_str and c_str not in entry["concepts"]:
                    entry["concepts"].append(c_str)

            chg = _safe_float(row.get("change_pct"))
            if chg is not None:
                entry["_change_pcts"].append(chg)

            entry["sources"][source_key] = {
                "rank": rank,
                "change_pct": round(chg, 2) if chg is not None else None,
                "raw_score": _safe_float(row.get("raw_score")),
                "rank_change": _safe_int(row.get("rank_change")),
            }

    # Compute raw weighted heat scores
    raw_heats: Dict[str, float] = {}
    for code, entry in stock_map.items():
        weighted = 0.0
        for source_key, _label, weight in SOURCE_META:
            s_info = entry["sources"].get(source_key)
            if s_info is None:
                continue
            total_n = source_sizes[source_key]
            rank = s_info["rank"]
            norm = max(0.0, 100.0 * (1.0 - (rank - 1) / max(total_n, 1)))
            weighted += weight * norm
        raw_heats[code] = weighted

    max_heat = max(raw_heats.values(), default=0.0)

    stocks: List[Dict[str, Any]] = []
    limit_up_count = 0
    limit_down_count = 0
    up_count = 0
    down_count = 0
    flat_count = 0
    full_coverage_count = 0
    resonance_count = 0
    valid_changes: List[float] = []

    for code, entry in stock_map.items():
        ranks = [s["rank"] for s in entry["sources"].values()]
        board_count = len(ranks)
        best_rank = min(ranks)
        avg_rank = round(sum(ranks) / board_count, 1)
        rank_std = round(statistics.pstdev(ranks), 1) if board_count >= 2 else 0.0
        consensus_score = (
            round(max(0.0, min(100.0, 100.0 - rank_std * 2.5)))
            if board_count >= 2
            else None
        )
        heat_score = round((raw_heats[code] / max_heat) * 100.0, 1) if max_heat > 0 else 0.0

        chgs = entry["_change_pcts"]
        median_chg = round(statistics.median(chgs), 2) if chgs else None
        threshold = _limit_threshold(code)
        is_limit_up = any(c >= threshold for c in chgs)
        is_limit_down = any(c <= -threshold for c in chgs)

        if is_limit_up:
            limit_up_count += 1
        if is_limit_down:
            limit_down_count += 1
        if median_chg is not None:
            valid_changes.append(median_chg)
            if median_chg > 0:
                up_count += 1
            elif median_chg < 0:
                down_count += 1
            else:
                flat_count += 1
        if board_count >= len(SOURCE_META):
            full_coverage_count += 1
        if board_count >= 3:
            resonance_count += 1

        stocks.append(
            {
                "code": code,
                "name": entry["name"] or code,
                "heat_score": heat_score,
                "board_count": board_count,
                "best_rank": best_rank,
                "avg_rank": avg_rank,
                "rank_std": rank_std,
                "consensus_score": consensus_score,
                "change_pct": median_chg,
                "is_limit_up": is_limit_up,
                "is_limit_down": is_limit_down,
                "concepts": entry["concepts"][:6],
                "popularity_tag": entry["popularity_tag"],
                "sources": entry["sources"],
            }
        )

    stocks.sort(key=lambda x: (-x["heat_score"], -x["board_count"], x["best_rank"], x["code"]))
    for idx, item in enumerate(stocks, 1):
        item["rank"] = idx

    avg_change = round(sum(valid_changes) / len(valid_changes), 2) if valid_changes else 0.0

    # Rank concepts by change_pct for strength indicator
    sorted_by_chg = sorted(
        concepts,
        key=lambda c: c.get("change_pct") if c.get("change_pct") is not None else -999.0,
        reverse=True,
    )
    chg_rank_map = {c["code"]: idx for idx, c in enumerate(sorted_by_chg, 1)}
    for c in concepts:
        c["change_rank"] = chg_rank_map.get(c["code"])

    return {
        "generated_at": generated_at or now_cn().strftime("%Y-%m-%d %H:%M:%S"),
        "source_meta": [
            {"key": k, "label": label, "weight": weight} for k, label, weight in SOURCE_META
        ],
        "source_status": source_status,
        "kpi": {
            "total_stocks": len(stocks),
            "limit_up_count": limit_up_count,
            "limit_down_count": limit_down_count,
            "up_count": up_count,
            "down_count": down_count,
            "flat_count": flat_count,
            "avg_change_pct": avg_change,
            "full_coverage_count": full_coverage_count,
            "resonance_count": resonance_count,
            "active_sources": sum(1 for st in source_status.values() if st.get("ok")),
        },
        "stocks": stocks,
        "concepts": concepts,
    }


class HotRankService:
    """Fetches, normalizes, caches, and aggregates A-share multi-source hot ranks."""

    def __init__(self, cache_ttl_seconds: int = 60):
        self.cache_ttl_seconds = cache_ttl_seconds
        self._cache: Optional[Dict[str, Any]] = None
        self._cache_ts: float = 0.0
        self._lock = asyncio.Lock()

    async def get_summary(self, *, force: bool = False) -> Dict[str, Any]:
        now_ts = time.monotonic()
        if not force and self._cache is not None and (now_ts - self._cache_ts) < self.cache_ttl_seconds:
            return {**self._cache, "cache_hit": True}

        async with self._lock:
            now_ts = time.monotonic()
            if not force and self._cache is not None and (now_ts - self._cache_ts) < self.cache_ttl_seconds:
                return {**self._cache, "cache_hit": True}

            snapshot = await self._fetch_and_aggregate()
            self._cache = snapshot
            self._cache_ts = time.monotonic()
            return {**snapshot, "cache_hit": False}

    async def _fetch_and_aggregate(self) -> Dict[str, Any]:
        async with httpx.AsyncClient(headers=DEFAULT_HEADERS, timeout=12.0, follow_redirects=True) as client:
            results = await asyncio.gather(
                self._fetch_ths_stocks(client, THS_1H_URL),
                self._fetch_ths_stocks(client, THS_24H_URL),
                self._fetch_eastmoney_hot(client),
                self._fetch_xueqiu_hot(client),
                self._fetch_ths_concepts(client),
                return_exceptions=True,
            )

        source_rows: Dict[str, List[Dict[str, Any]]] = {}
        source_status: Dict[str, Dict[str, Any]] = {}
        keys = ["ths_1h", "ths_24h", "eastmoney", "xueqiu"]

        for idx, key in enumerate(keys):
            res = results[idx]
            if isinstance(res, Exception):
                logger.warning("HotRank source {} failed: {}", key, res)
                source_rows[key] = []
                source_status[key] = {"ok": False, "count": 0, "error": str(res)}
            else:
                source_rows[key] = res
                source_status[key] = {"ok": True, "count": len(res), "error": ""}

        concepts_res = results[4]
        if isinstance(concepts_res, Exception):
            logger.warning("HotRank THS concepts failed: {}", concepts_res)
            concepts = []
        else:
            concepts = concepts_res

        # Enrich Eastmoney-only rows (which only contain code & rank) with Tencent live quotes
        known_codes = set()
        for k in ("ths_1h", "ths_24h", "xueqiu"):
            for item in source_rows.get(k) or []:
                known_codes.add(_normalize_code(item.get("code")))

        em_missing = [
            _normalize_code(item.get("code"))
            for item in source_rows.get("eastmoney") or []
            if _normalize_code(item.get("code")) not in known_codes
        ]
        # Also fetch quotes for all Eastmoney rows so Eastmoney source card has its own % change
        em_all_codes = [_normalize_code(item.get("code")) for item in source_rows.get("eastmoney") or []]
        quote_codes = list(dict.fromkeys([c for c in em_all_codes if len(c) == 6]))
        if quote_codes:
            try:
                quotes = await tencent_api.get_quotes_batch(quote_codes)
                for item in source_rows.get("eastmoney") or []:
                    code = _normalize_code(item.get("code"))
                    q = quotes.get(code)
                    if q:
                        if not item.get("name"):
                            item["name"] = q.get("name") or ""
                        if item.get("change_pct") is None:
                            item["change_pct"] = _safe_float(q.get("change_pct"))
            except Exception as exc:
                logger.warning("HotRank Tencent quote enrichment failed (missing={}): {}", len(em_missing), exc)

        return aggregate_hot_rank_snapshot(source_rows, concepts, source_status)

    async def _fetch_ths_stocks(self, client: httpx.AsyncClient, url: str) -> List[Dict[str, Any]]:
        resp = await client.get(url)
        resp.raise_for_status()
        payload = resp.json()
        raw_list = ((payload.get("data") or {}).get("stock_list")) or []
        out: List[Dict[str, Any]] = []
        for idx, item in enumerate(raw_list, 1):
            tag = item.get("tag") or {}
            out.append(
                {
                    "code": _normalize_code(item.get("code")),
                    "name": str(item.get("name") or "").strip(),
                    "rank": _safe_int(item.get("order")) or idx,
                    "change_pct": _safe_float(item.get("rise_and_fall")),
                    "raw_score": _safe_float(item.get("rate")),
                    "rank_change": _safe_int(item.get("hot_rank_chg")),
                    "concepts": list(tag.get("concept_tag") or []),
                    "popularity_tag": str(tag.get("popularity_tag") or "").strip(),
                }
            )
        return out

    async def _fetch_ths_concepts(self, client: httpx.AsyncClient) -> List[Dict[str, Any]]:
        resp = await client.get(THS_CONCEPT_URL)
        resp.raise_for_status()
        payload = resp.json()
        raw_list = ((payload.get("data") or {}).get("plate_list")) or []
        out: List[Dict[str, Any]] = []
        for idx, item in enumerate(raw_list, 1):
            out.append(
                {
                    "rank": _safe_int(item.get("order")) or idx,
                    "code": str(item.get("code") or "").strip(),
                    "name": str(item.get("name") or "").strip(),
                    "change_pct": _safe_float(item.get("rise_and_fall")),
                    "hot_tag": str(item.get("hot_tag") or "").strip(),
                    "limit_up_tag": str(item.get("tag") or "").strip(),
                    "raw_score": _safe_float(item.get("rate")),
                    "rank_change": _safe_int(item.get("hot_rank_chg")),
                }
            )
        return out

    async def _fetch_eastmoney_hot(self, client: httpx.AsyncClient) -> List[Dict[str, Any]]:
        body = {
            "appId": "appId01",
            "globalId": "786e4c21-70dc-435a-93bb-38",
            "marketType": "",
            "pageNo": 1,
            "pageSize": 100,
        }
        resp = await client.post(EM_HOT_URL, json=body)
        resp.raise_for_status()
        payload = resp.json()
        raw_list = payload.get("data") or []
        out: List[Dict[str, Any]] = []
        for idx, item in enumerate(raw_list, 1):
            out.append(
                {
                    "code": _normalize_code(item.get("sc")),
                    "name": "",
                    "rank": _safe_int(item.get("rk")) or idx,
                    "change_pct": None,
                    "raw_score": None,
                    "rank_change": _safe_int(item.get("rc")),
                    "concepts": [],
                }
            )
        return out

    async def _fetch_xueqiu_hot(self, client: httpx.AsyncClient) -> List[Dict[str, Any]]:
        # Warm up session cookie on xueqiu.com first
        try:
            await client.get(XUEQIU_HOME_URL)
        except Exception:
            pass
        resp = await client.get(XUEQIU_HOT_URL, headers={"Referer": XUEQIU_HOME_URL})
        resp.raise_for_status()
        payload = resp.json()
        raw_list = ((payload.get("data") or {}).get("items")) or []
        out: List[Dict[str, Any]] = []
        for idx, item in enumerate(raw_list, 1):
            out.append(
                {
                    "code": _normalize_code(item.get("code") or item.get("symbol")),
                    "name": str(item.get("name") or "").strip(),
                    "rank": idx,
                    "change_pct": _safe_float(item.get("percent")),
                    "raw_score": _safe_float(item.get("value")),
                    "rank_change": _safe_int(item.get("rank_change")),
                    "concepts": [],
                }
            )
        return out


hot_rank_service = HotRankService()
