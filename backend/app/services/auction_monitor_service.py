"""Dedicated Call-Auction Monitor service (inspired by Duanxianxia JJYD + HiThink official API)."""
from __future__ import annotations

import asyncio
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.data_collectors.tencent_api import tencent_api
from app.models.auction_snapshot import AuctionCheckpointSnapshot
from app.models.hithink_archive import HiThinkDailyArchive
from app.models.market_review import MarketReviewStockDaily
from app.models.watchlist import WatchlistItem
from app.services.hithink_finance_service import (
    HiThinkFinanceError,
    from_thscode,
    hithink_finance_service,
)
from app.utils.time_utils import today_cn

# Official HiThink auction warn_type catalog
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


def _limit_threshold_pct(code: str) -> float:
    six = from_thscode(code)
    if six.startswith(("30", "68")):
        return 19.5
    if six.startswith(("4", "8", "92")):
        return 29.0
    return 9.5


def _estimate_seal_yuan(
    auction_price: Optional[float],
    auction_unmatched: Optional[float],
    auction_amount: Optional[float],
) -> float:
    """Estimate unmatched sealing order value in yuan (fallback to auction_amount when unmatched is 0)."""
    price = float(auction_price or 0)
    unmatched = abs(float(auction_unmatched or 0))
    if price > 0 and unmatched > 0:
        # HiThink auction_unmatched is reported in hands (100 shares) or shares; guard scale
        val = unmatched * price * 100.0
        if auction_amount and auction_amount > 0 and val > auction_amount * 200:
            val = unmatched * price
        return round(val, 2)
    return round(float(auction_amount or 0), 2)


def _split_concepts(reason: Optional[str]) -> List[str]:
    if not reason:
        return []
    text = str(reason).replace("；", "+").replace("、", "+").replace(",", "+").replace("/", "+")
    parts = [p.strip() for p in text.split("+") if p.strip()]
    return parts[:2]


def _format_board_label(row: Optional[MarketReviewStockDaily], direction: str = "up") -> str:
    if row is None:
        return ""
    if direction == "down":
        return "跌停关注"
    today_days = int(row.today_continuous_days or 0)
    yest_days = int(row.yesterday_continuous_days or 0)
    if today_days >= 2:
        return f"{today_days}板"
    if today_days == 1 or row.today_sealed_close:
        return "首板"
    if yest_days >= 2:
        return f"昨{yest_days}板"
    if yest_days == 1 or row.yesterday_limit_up:
        return "昨首板"
    return ""


class AuctionMonitorService:
    """Orchestrates the 4-zone Auction Monitor overview, 10 ranking tabs, and 09:15/09:20/09:25 capture."""

    async def _get_available_dates(self, db: AsyncSession) -> List[str]:
        """Collect descending available trade dates from HiThink + local DB."""
        dates_set = set()
        if hithink_finance_service.is_configured():
            for d in await hithink_finance_service.get_auction_opportunity_dates():
                dates_set.add(d)

        try:
            stmt = (
                select(MarketReviewStockDaily.trade_date)
                .distinct()
                .order_by(desc(MarketReviewStockDaily.trade_date))
                .limit(20)
            )
            for d in (await db.execute(stmt)).scalars().all():
                if isinstance(d, date):
                    dates_set.add(d.isoformat())
        except Exception:
            pass

        try:
            stmt2 = (
                select(AuctionCheckpointSnapshot.trade_date)
                .distinct()
                .order_by(desc(AuctionCheckpointSnapshot.trade_date))
                .limit(20)
            )
            for d in (await db.execute(stmt2)).scalars().all():
                if d:
                    dates_set.add(str(d))
        except Exception:
            pass

        return sorted(dates_set, reverse=True)

    async def _resolve_active_and_prev_dates(
        self,
        db: AsyncSession,
        requested_date: Optional[str],
    ) -> Tuple[str, List[str], Optional[str]]:
        available = await self._get_available_dates(db)
        active = requested_date or (available[0] if available else today_cn().isoformat())
        if active not in available:
            available = sorted({*available, active}, reverse=True)
        idx = available.index(active)
        three_days = available[idx : idx + 3]
        prev_day = available[idx + 1] if idx + 1 < len(available) else None
        return active, three_days, prev_day

    async def _load_review_map(
        self,
        db: AsyncSession,
        trade_date_str: str,
    ) -> Dict[str, MarketReviewStockDaily]:
        try:
            d_obj = date.fromisoformat(trade_date_str)
        except ValueError:
            return {}
        stmt = select(MarketReviewStockDaily).where(MarketReviewStockDaily.trade_date == d_obj)
        rows = (await db.execute(stmt)).scalars().all()
        return {from_thscode(r.stock_code): r for r in rows}

    async def _load_checkpoint_rows(
        self,
        db: AsyncSession,
        trade_date_str: str,
        direction: str,
    ) -> Dict[str, Dict[str, AuctionCheckpointSnapshot]]:
        stmt = select(AuctionCheckpointSnapshot).where(
            AuctionCheckpointSnapshot.trade_date == trade_date_str,
            AuctionCheckpointSnapshot.direction == direction,
        )
        rows = (await db.execute(stmt)).scalars().all()
        grouped: Dict[str, Dict[str, AuctionCheckpointSnapshot]] = {}
        for r in rows:
            grouped.setdefault(r.stock_code, {})[r.checkpoint] = r
        return grouped

    async def _fetch_opp_items(
        self,
        *,
        trade_date: str,
        warn_types: str,
        market: str = "a_share",
        exclude_st: bool = True,
        pages: int = 2,
        force: bool = False,
    ) -> List[Dict[str, Any]]:
        """Fetch up to `pages * 20` auction opportunities cleanly (gracefully ignoring code=3002)."""
        items: List[Dict[str, Any]] = []
        for p in range(1, max(pages, 1) + 1):
            try:
                res = await hithink_finance_service.get_auction_opportunities(
                    trade_date=trade_date,
                    market=market,
                    exclude_st=exclude_st,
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

    async def _build_day_zone(
        self,
        db: AsyncSession,
        trade_date_str: str,
        *,
        direction: str,
        is_active_day: bool,
        force: bool = False,
    ) -> Dict[str, Any]:
        """Build one Red (up) or Green (down) day column with 09:15 / 09:20 / 09:25 seal evolution."""
        ckpt_map, review_map = await asyncio.gather(
            self._load_checkpoint_rows(db, trade_date_str, direction),
            self._load_review_map(db, trade_date_str),
        )

        warn_codes = "68710,68715,68713" if direction == "up" else "68711,68716,68714"
        opp_items: List[Dict[str, Any]] = []
        if hithink_finance_service.is_configured():
            opp_items = await self._fetch_opp_items(
                trade_date=trade_date_str,
                warn_types=warn_codes,
                exclude_st=False,
                pages=2 if is_active_day else 1,
                force=force,
            )

        # Merge candidates by stock_code
        candidates: Dict[str, Dict[str, Any]] = {}
        for code, ckpts in ckpt_map.items():
            ref = ckpts.get("0925") or ckpts.get("0920") or ckpts.get("0915")
            if not ref:
                continue
            s0915 = ckpts["0915"].seal_amount_yuan if "0915" in ckpts else None
            s0920 = ckpts["0920"].seal_amount_yuan if "0920" in ckpts else None
            s0925 = ckpts["0925"].seal_amount_yuan if "0925" in ckpts else None
            candidates[code] = {
                "stock_code": code,
                "stock_name": ref.stock_name or code,
                "board_label": ref.board_label or _format_board_label(review_map.get(code), direction),
                "concepts": ref.concepts_json or _split_concepts(review_map.get(code).limit_up_reason if code in review_map else ""),
                "seal_0915": s0915,
                "seal_0920": s0920,
                "seal_0925": s0925,
                "auction_pct": ref.auction_pct,
                "auction_amount": ref.auction_amount,
                "auction_unmatched": ref.auction_unmatched,
                "warn_name": "",
            }

        for item in opp_items:
            code = from_thscode(item.get("ticker") or item.get("thscode") or "")
            if len(code) != 6:
                continue
            bid_pct = float(item.get("bid_change_ratio") or 0) * 100.0
            bid_amt = float(item.get("bid_amount") or 0)
            warn_name = str(item.get("warn_name") or AUCTION_WARN_LABELS.get(str(item.get("warn_type") or ""), ""))
            rev = review_map.get(code)
            if code not in candidates:
                candidates[code] = {
                    "stock_code": code,
                    "stock_name": str(item.get("name") or (rev.stock_name if rev else code)),
                    "board_label": _format_board_label(rev, direction) or warn_name,
                    "concepts": _split_concepts(rev.limit_up_reason if rev else ""),
                    "seal_0915": None,
                    "seal_0920": None,
                    "seal_0925": bid_amt if bid_amt > 0 else None,
                    "auction_pct": round(bid_pct, 2),
                    "auction_amount": bid_amt,
                    "auction_unmatched": None,
                    "warn_name": warn_name,
                }
            else:
                entry = candidates[code]
                if not entry["warn_name"]:
                    entry["warn_name"] = warn_name
                if entry["seal_0925"] is None and bid_amt > 0:
                    entry["seal_0925"] = bid_amt

        # Enrich active day with exact batch HiThink auction/snapshot + live Tencent quotes
        codes_list = list(candidates.keys())[:60]
        if is_active_day and codes_list:
            snap_task = (
                hithink_finance_service.get_auction_snapshots_batch(codes_list, stage="final", force=force)
                if hithink_finance_service.is_configured()
                else asyncio.sleep(0, result={})
            )
            quote_task = tencent_api.get_quotes_batch(codes_list)
            snaps, quotes = await asyncio.gather(snap_task, quote_task, return_exceptions=True)
            snaps = snaps if isinstance(snaps, dict) else {}
            quotes = quotes if isinstance(quotes, dict) else {}

            for code in codes_list:
                entry = candidates[code]
                snap = snaps.get(code)
                if snap:
                    auc_pct = snap.get("auction_pct")
                    auc_amt = snap.get("auction_amount")
                    auc_unm = snap.get("auction_unmatched")
                    auc_px = snap.get("auction_price")
                    est_seal = _estimate_seal_yuan(auc_px, auc_unm, auc_amt)
                    if auc_pct is not None:
                        entry["auction_pct"] = round(float(auc_pct), 2)
                    if auc_amt is not None:
                        entry["auction_amount"] = float(auc_amt)
                    entry["auction_unmatched"] = auc_unm
                    if entry["seal_0925"] is None or est_seal > (entry["seal_0925"] or 0):
                        entry["seal_0925"] = est_seal
                q = quotes.get(code)
                if q:
                    entry["current_price"] = q.get("price")
                    entry["current_change_pct"] = q.get("change_pct")
                    if not entry["stock_name"] or entry["stock_name"] == code:
                        entry["stock_name"] = q.get("name") or code

        rows = list(candidates.values())
        for r in rows:
            s15 = r.get("seal_0915")
            s20 = r.get("seal_0920")
            r["withdraw_warning"] = bool(s15 and s20 is not None and s15 > 0 and s20 < s15 * 0.5)
            thresh = _limit_threshold_pct(r["stock_code"])
            pct = float(r.get("auction_pct") or 0)
            r["is_one_word"] = (pct >= thresh) if direction == "up" else (pct <= -thresh)

        rows.sort(
            key=lambda x: (
                1 if x.get("is_one_word") else 0,
                float(x.get("seal_0925") or x.get("seal_0920") or x.get("seal_0915") or x.get("auction_amount") or 0),
            ),
            reverse=True,
        )
        rows = rows[:40]
        one_word_count = sum(1 for r in rows if r.get("is_one_word"))
        total_seal = sum(float(r.get("seal_0925") or r.get("auction_amount") or 0) for r in rows if r.get("is_one_word"))
        if total_seal == 0:
            total_seal = sum(float(r.get("seal_0925") or r.get("auction_amount") or 0) for r in rows[:10])

        return {
            "trade_date": trade_date_str,
            "direction": direction,
            "is_active": is_active_day,
            "one_word_count": one_word_count,
            "total_seal_yuan": round(total_seal, 2),
            "items": rows,
        }

    async def get_overview(
        self,
        db: AsyncSession,
        *,
        trade_date: Optional[str] = None,
        force: bool = False,
    ) -> Dict[str, Any]:
        active_date, three_days, _ = await self._resolve_active_and_prev_dates(db, trade_date)
        available_dates = await self._get_available_dates(db)

        benchmark_task = (
            hithink_finance_service.get_short_term_benchmark(trade_date=active_date, force=force)
            if hithink_finance_service.is_configured()
            else asyncio.sleep(0, result={"data": {"item": []}})
        )
        red_tasks = [
            self._build_day_zone(db, d, direction="up", is_active_day=(idx == 0), force=force)
            for idx, d in enumerate(three_days)
        ]
        green_task = self._build_day_zone(db, active_date, direction="down", is_active_day=True, force=force)

        results = await asyncio.gather(benchmark_task, green_task, *red_tasks, return_exceptions=True)
        bench_raw = results[0] if not isinstance(results[0], Exception) else {"data": {"item": []}}
        green_zone = results[1] if not isinstance(results[1], Exception) else {
            "trade_date": active_date,
            "direction": "down",
            "is_active": True,
            "one_word_count": 0,
            "total_seal_yuan": 0,
            "items": [],
        }
        red_zones = [
            r for r in results[2:] if not isinstance(r, Exception)
        ]

        benchmark_items = (bench_raw.get("data") or {}).get("item") or []
        return {
            "configured": hithink_finance_service.is_configured(),
            "active_date": active_date,
            "available_dates": available_dates[:30],
            "benchmark": benchmark_items,
            "red_zones": red_zones,
            "green_zone": green_zone,
        }

    async def _enrich_ranking_rows(
        self,
        raw_rows: List[Dict[str, Any]],
        *,
        need_auction_snapshot: bool = True,
        force: bool = False,
    ) -> List[Dict[str, Any]]:
        if not raw_rows:
            return []
        codes = [r["stock_code"] for r in raw_rows if len(r.get("stock_code") or "") == 6][:80]
        snaps: Dict[str, Dict[str, Any]] = {}
        quotes: Dict[str, Dict[str, Any]] = {}

        tasks = [tencent_api.get_quotes_batch(codes)]
        if need_auction_snapshot and hithink_finance_service.is_configured():
            tasks.append(hithink_finance_service.get_auction_snapshots_batch(codes, stage="final", force=force))
        res = await asyncio.gather(*tasks, return_exceptions=True)
        if isinstance(res[0], dict):
            quotes = res[0]
        if len(res) > 1 and isinstance(res[1], dict):
            snaps = res[1]

        out: List[Dict[str, Any]] = []
        for r in raw_rows:
            code = r["stock_code"]
            snap = snaps.get(code) or {}
            q = quotes.get(code) or {}
            auc_price = snap.get("auction_price") if snap.get("auction_price") is not None else r.get("auction_price")
            auc_pct = snap.get("auction_pct") if snap.get("auction_pct") is not None else r.get("auction_pct")
            auc_amt = snap.get("auction_amount") if snap.get("auction_amount") is not None else r.get("auction_amount")
            auc_unm = snap.get("auction_unmatched")
            est_seal = _estimate_seal_yuan(auc_price, auc_unm, auc_amt) if (auc_unm is not None or auc_amt) else r.get("seal_amount_yuan")
            float_cap = snap.get("float_market_cap") or (
                float(q.get("circulating_value") or 0) * 1e8 if q.get("circulating_value") else r.get("float_market_cap")
            )
            prev_amt = r.get("previous_amount")
            yest_ratio = snap.get("auction_yesterday_ratio_pct")
            if yest_ratio is None and auc_amt and prev_amt and prev_amt > 0:
                yest_ratio = round((float(auc_amt) / float(prev_amt)) * 100.0, 2)

            out.append({
                **r,
                "stock_name": r.get("stock_name") or snap.get("name") or q.get("name") or code,
                "auction_price": auc_price,
                "auction_pct": round(float(auc_pct), 2) if auc_pct is not None else None,
                "auction_amount": auc_amt,
                "auction_unmatched": auc_unm,
                "seal_amount_yuan": est_seal,
                "auction_turnover_pct": snap.get("auction_turnover_pct"),
                "auction_yesterday_ratio_pct": yest_ratio,
                "auction_volume_ratio": snap.get("auction_volume_ratio"),
                "float_market_cap": float_cap,
                "current_price": q.get("price") or snap.get("last_price"),
                "current_change_pct": q.get("change_pct"),
                "current_amount": float(q.get("amount") or 0) * 1e4 if q.get("amount") else None,
            })
        return out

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
        active_date, _, prev_date = await self._resolve_active_and_prev_dates(db, trade_date)
        review_prev = await self._load_review_map(db, prev_date) if prev_date else {}
        review_cur = await self._load_review_map(db, active_date)
        rows: List[Dict[str, Any]] = []

        def _from_opp(opp_list: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
            seen = set()
            res_list = []
            for item in opp_list:
                code = from_thscode(item.get("ticker") or item.get("thscode") or "")
                if len(code) != 6 or code in seen:
                    continue
                seen.add(code)
                rev = review_cur.get(code) or review_prev.get(code)
                w_name = str(item.get("warn_name") or AUCTION_WARN_LABELS.get(str(item.get("warn_type") or ""), ""))
                res_list.append({
                    "stock_code": code,
                    "stock_name": str(item.get("name") or (rev.stock_name if rev else code)),
                    "warn_name": w_name,
                    "warn_timestamp": item.get("warn_timestamp"),
                    "auction_price": item.get("bid_price"),
                    "auction_pct": round(float(item.get("bid_change_ratio") or 0) * 100.0, 2),
                    "auction_amount": item.get("bid_amount"),
                    "previous_amount": item.get("previous_amount"),
                    "board_label": _format_board_label(rev),
                    "concepts": _split_concepts(rev.limit_up_reason if rev else ""),
                })
            return res_list

        if tab == "limit_up_bid":
            opps = await self._fetch_opp_items(trade_date=active_date, warn_types="68710,68715", market=market, exclude_st=exclude_st, pages=2, force=force)
            rows = await self._enrich_ranking_rows(_from_opp(opps), force=force)
            rows.sort(key=lambda x: float(x.get("seal_amount_yuan") or x.get("auction_amount") or 0), reverse=True)

        elif tab == "yesterday_limit_up":
            raw = [
                {
                    "stock_code": code,
                    "stock_name": r.stock_name,
                    "board_label": f"{r.today_continuous_days}板" if (r.today_continuous_days or 0) >= 2 else "首板",
                    "yesterday_change_pct": r.change_pct,
                    "previous_amount": r.amount,
                    "concepts": _split_concepts(r.limit_up_reason),
                }
                for code, r in review_prev.items()
                if r.today_sealed_close and (not exclude_st or not r.is_st)
            ][:60]
            rows = await self._enrich_ranking_rows(raw, force=force)
            rows.sort(key=lambda x: float(x.get("auction_pct") or -99), reverse=True)

        elif tab == "volume_surge":
            opps = await self._fetch_opp_items(trade_date=active_date, warn_types="68713,68710,68715", market=market, exclude_st=exclude_st, pages=2, force=force)
            rows = await self._enrich_ranking_rows(_from_opp(opps), force=force)
            rows.sort(key=lambda x: float(x.get("auction_yesterday_ratio_pct") or 0), reverse=True)

        elif tab == "grab":
            opps = await self._fetch_opp_items(trade_date=active_date, warn_types="68713,68717", market=market, exclude_st=exclude_st, pages=2, force=force)
            rows = await self._enrich_ranking_rows(_from_opp(opps), force=force)
            rows.sort(key=lambda x: float(x.get("auction_amount") or 0), reverse=True)

        elif tab == "dump_cancel":
            opps = await self._fetch_opp_items(trade_date=active_date, warn_types="68714,68712,68718", market=market, exclude_st=exclude_st, pages=2, force=force)
            rows = await self._enrich_ranking_rows(_from_opp(opps), force=force)
            rows.sort(key=lambda x: float(x.get("auction_pct") or 0))

        elif tab == "yesterday_broken":
            raw = [
                {
                    "stock_code": code,
                    "stock_name": r.stock_name,
                    "board_label": "昨炸板",
                    "yesterday_change_pct": r.change_pct,
                    "previous_amount": r.amount,
                    "concepts": _split_concepts(r.limit_up_reason),
                }
                for code, r in review_prev.items()
                if r.today_broken and (not exclude_st or not r.is_st)
            ][:60]
            rows = await self._enrich_ranking_rows(raw, force=force)
            rows.sort(key=lambda x: float(x.get("auction_pct") or -99), reverse=True)

        elif tab == "yesterday_failed":
            raw = [
                {
                    "stock_code": code,
                    "stock_name": r.stock_name,
                    "board_label": f"昨{r.yesterday_continuous_days}断",
                    "yesterday_change_pct": r.change_pct,
                    "previous_amount": r.amount,
                    "concepts": _split_concepts(r.limit_up_reason),
                }
                for code, r in review_prev.items()
                if (r.yesterday_continuous_days or 0) >= 2 and not r.today_sealed_close and (not exclude_st or not r.is_st)
            ][:60]
            rows = await self._enrich_ranking_rows(raw, force=force)
            rows.sort(key=lambda x: float(x.get("auction_pct") or -99), reverse=True)

        elif tab == "yesterday_lhb":
            lhb_items: List[Dict[str, Any]] = []
            lhb_date = prev_date or active_date
            try:
                stmt = (
                    select(HiThinkDailyArchive)
                    .where(HiThinkDailyArchive.archive_type == "lhb_all")
                    .order_by(desc(HiThinkDailyArchive.trade_date))
                    .limit(2)
                )
                arc_rows = (await db.execute(stmt)).scalars().all()
                chosen = next((a for a in arc_rows if a.trade_date <= active_date), arc_rows[0] if arc_rows else None)
                if chosen and isinstance(chosen.payload_json, dict):
                    lhb_date = chosen.trade_date
                    lhb_items = list(chosen.payload_json.get("stock_items") or [])
            except Exception:
                pass
            if not lhb_items and hithink_finance_service.is_configured():
                try:
                    res_lhb = await hithink_finance_service.get_dragon_tiger_list(board_type="all")
                    lhb_date = (res_lhb.get("data") or {}).get("trade_date") or lhb_date
                    lhb_items = list((res_lhb.get("data") or {}).get("stock_items") or [])
                except Exception:
                    pass

            seen = set()
            raw = []
            for item in lhb_items:
                code = from_thscode(item.get("ticker") or item.get("thscode") or "")
                if len(code) != 6 or code in seen:
                    continue
                seen.add(code)
                concepts = [c.get("name") for c in (item.get("concept_list") or []) if c.get("name")][:2]
                raw.append({
                    "stock_code": code,
                    "stock_name": str(item.get("name") or code),
                    "yesterday_change_pct": round(float(item.get("change") or 0) * 100.0, 2),
                    "lhb_net_value": item.get("net_value"),
                    "lhb_org_net_value": item.get("org_net_value"),
                    "lhb_hot_money_net_value": item.get("hot_money_net_value"),
                    "lhb_trade_date": lhb_date,
                    "has_lhb": True,
                    "concepts": concepts,
                })
                if len(raw) >= 50:
                    break
            rows = await self._enrich_ranking_rows(raw, force=force)
            rows.sort(key=lambda x: float(x.get("auction_pct") or -99), reverse=True)

        elif tab == "auction_limit_up":
            opps = await self._fetch_opp_items(trade_date=active_date, warn_types="68715,68710,68713", market=market, exclude_st=exclude_st, pages=2, force=force)
            enriched = await self._enrich_ranking_rows(_from_opp(opps), force=force)
            rows = [r for r in enriched if float(r.get("auction_pct") or 0) >= _limit_threshold_pct(r["stock_code"]) - 1.0]
            rows.sort(key=lambda x: float(x.get("seal_amount_yuan") or x.get("auction_amount") or 0), reverse=True)

        elif tab == "auction_limit_down":
            opps = await self._fetch_opp_items(trade_date=active_date, warn_types="68716,68711,68714", market=market, exclude_st=exclude_st, pages=2, force=force)
            enriched = await self._enrich_ranking_rows(_from_opp(opps), force=force)
            rows = [r for r in enriched if float(r.get("auction_pct") or 0) <= -(_limit_threshold_pct(r["stock_code"]) - 2.0)]
            rows.sort(key=lambda x: float(x.get("auction_pct") or 0))

        return {
            "tab": tab,
            "trade_date": active_date,
            "prev_date": prev_date,
            "count": len(rows),
            "items": rows,
        }

    async def capture_checkpoint(
        self,
        db: AsyncSession,
        *,
        checkpoint: str = "0925",
        trade_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Capture 09:15 / 09:20 / 09:25 auction snapshots into SQLite for sealing evolution tracking."""
        if not hithink_finance_service.is_configured():
            return {"captured": 0, "checkpoint": checkpoint, "reason": "unconfigured"}

        active_date, _, prev_date = await self._resolve_active_and_prev_dates(db, trade_date)
        stage = "live" if checkpoint in ("0915", "0920") else "final"

        up_opps, down_opps = await asyncio.gather(
            self._fetch_opp_items(trade_date=active_date, warn_types="68710,68715", exclude_st=False, pages=2, force=True),
            self._fetch_opp_items(trade_date=active_date, warn_types="68711,68716", exclude_st=False, pages=2, force=True),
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

        target_codes = list(code_dir.keys())[:100]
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
            board_label = _format_board_label(rev, direction)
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
        return {"captured": captured, "checkpoint": checkpoint, "trade_date": active_date}


auction_monitor_service = AuctionMonitorService()
