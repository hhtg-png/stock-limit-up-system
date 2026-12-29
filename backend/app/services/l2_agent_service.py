"""
独立容器 Level-2 视觉取数、四维全景连拍、全天大单分时拆解与双源融合数据包服务。
仅通过宿主机 127.0.0.1 + Token 访问隔离的 Docker Wine L2 Agent，不暴露任何公网端口。
"""
import asyncio
import re
import time
from datetime import datetime
from typing import Any, Dict, List, Optional
from urllib.parse import unquote

import httpx
from loguru import logger
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.models.limit_up import LimitUpRecord
from app.services.hithink_finance_service import hithink_finance_service

STOCK_CODE_RE = re.compile(r"^\d{6}$")
VALID_REGIONS = {
    "full",
    "intraday",
    "orderbook",
    "deals",
    "big_entrust",
    "jgjs",
    "price_vol",
    "bundle",
}
PANORAMA_VIEWS = ("overview", "jgjs", "price_vol")

# 锁定的 1920x1080 通达信 L2 版面坐标（底部 逐笔委托 开启状态）
TDX_COORD_ZIJIN_BOYI = (226, 714)    # 资金博弈副图
TDX_COORD_JINGGUA_CHE = (442, 714)   # 净挂净撤副图
TDX_COORD_CHART_SAFE = (500, 300)    # 分时画布聚焦点


class L2AgentError(Exception):
    def __init__(self, message: str, status_code: int = 502):
        super().__init__(message)
        self.status_code = status_code


class L2AgentService:
    def __init__(self) -> None:
        self._agent_lock = asyncio.Lock()
        # 缓存四维全景连拍结果: code -> {"ts": float, "meta": dict, "images": {view: bytes}}
        self._panorama_cache: Dict[str, Dict[str, Any]] = {}
        self._panorama_ttl = 15.0
        # 缓存全天大单分时拆解: (code, min_wan) -> (ts, dict)
        self._big_ticks_cache: Dict[tuple[str, float], tuple[float, Dict[str, Any]]] = {}
        self._big_ticks_ttl = 20.0

    def is_configured(self) -> bool:
        return bool(
            settings.L2_AGENT_ENABLED
            and settings.L2_AGENT_URL
            and settings.L2_AGENT_TOKEN
        )

    def _headers(self) -> Dict[str, str]:
        return {"X-L2-Token": settings.L2_AGENT_TOKEN or ""}

    def _base_url(self) -> str:
        return (settings.L2_AGENT_URL or "http://127.0.0.1:8123").rstrip("/")

    async def _post_action(self, client: httpx.AsyncClient, **params: Any) -> None:
        clean_params = {k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in params.items() if v is not None}
        await client.post(
            f"{self._base_url()}/action",
            params=clean_params,
            headers=self._headers(),
        )

    async def get_status(self) -> Dict[str, Any]:
        if not self.is_configured():
            return {
                "configured": False,
                "online": False,
                "message": "L2 视觉节点未启用（请在后端 .env 配置 L2_AGENT_ENABLED / L2_AGENT_TOKEN）",
            }
        try:
            async with httpx.AsyncClient(timeout=4.0) as client:
                resp = await client.get(
                    f"{self._base_url()}/health",
                    headers=self._headers(),
                )
            if resp.status_code != 200:
                return {
                    "configured": True,
                    "online": False,
                    "message": f"L2 节点返回异常状态 {resp.status_code}",
                }
            data = resp.json()
            windows = data.get("windows") or []
            main_title = windows[0].get("title", "") if windows else ""
            wine_info = data.get("wine") or {}
            return {
                "configured": True,
                "online": bool(data.get("ok")),
                "client_window": main_title,
                "window_count": len(windows),
                "wine_rss_mb": wine_info.get("total_rss_mb", 0.0),
                "vnc_running": bool(data.get("vnc_running")),
                "last_code": data.get("last_code"),
                "last_snap_ts": data.get("last_snap_ts"),
            }
        except Exception as exc:
            logger.warning(f"L2 agent health check failed: {exc}")
            return {
                "configured": True,
                "online": False,
                "message": f"无法连接 L2 视觉节点: {exc}",
            }

    async def _raw_snap(
        self,
        client: httpx.AsyncClient,
        code: str = "raw",
        region: str = "full",
        force: bool = False,
        wait_ms: int = 1500,
    ) -> tuple[bytes, Dict[str, str]]:
        params = {
            "code": code,
            "region": region,
            "force": "true" if force else "false",
            "wait_ms": str(max(400, min(5000, wait_ms))),
            "fmt": "png",
        }
        resp = await client.get(
            f"{self._base_url()}/snap",
            params=params,
            headers=self._headers(),
        )
        if resp.status_code != 200:
            raise L2AgentError(
                f"L2 视觉节点抓图失败 (HTTP {resp.status_code})",
                status_code=502,
            )
        meta_headers = {
            "X-L2-Code": resp.headers.get("x-l2-code", code),
            "X-L2-Latency-Ms": resp.headers.get("x-l2-latency-ms", "0"),
            "X-L2-Cache": resp.headers.get("x-l2-cache", "MISS"),
            "X-L2-Diff-Score": resp.headers.get("x-l2-diff-score", "0"),
            "X-L2-Window-Title": resp.headers.get("x-l2-window-title", ""),
        }
        return resp.content, meta_headers

    async def capture_snapshot_png(
        self,
        stock_code: str,
        *,
        region: str = "full",
        force: bool = False,
        wait_ms: int = 1600,
    ) -> tuple[bytes, Dict[str, str]]:
        if not STOCK_CODE_RE.fullmatch(stock_code):
            raise L2AgentError("股票代码必须为 6 位数字", status_code=400)
        if region not in VALID_REGIONS or region == "bundle":
            region = "full"
        if not self.is_configured():
            raise L2AgentError("L2 视觉节点未配置或未启用", status_code=503)

        # 动态切换视图（净挂净撤 / F2 分价表）自动复原回默认资金博弈全景
        if region in ("jgjs", "price_vol"):
            pano = await self.capture_panorama(stock_code, force=force)
            img = self.get_cached_panorama_image(stock_code, region)
            if not img:
                raise L2AgentError(f"未能生成视图 {region}", status_code=502)
            meta = pano["meta"]
            return img, {
                "X-L2-Code": stock_code,
                "X-L2-Latency-Ms": str(meta.get("latency_ms", 0)),
                "X-L2-Cache": "HIT" if meta.get("from_cache") else "MISS",
                "X-L2-Diff-Score": "0",
                "X-L2-Window-Title": meta.get("window_title_encoded", ""),
            }

        try:
            async with self._agent_lock:
                async with httpx.AsyncClient(
                    timeout=settings.L2_AGENT_TIMEOUT_SECONDS
                ) as client:
                    return await self._raw_snap(
                        client,
                        code=stock_code,
                        region=region,
                        force=force,
                        wait_ms=wait_ms,
                    )
        except L2AgentError:
            raise
        except Exception as exc:
            raise L2AgentError(f"连接 L2 视觉节点失败: {exc}", status_code=503) from exc

    async def capture_panorama(
        self,
        stock_code: str,
        *,
        force: bool = False,
    ) -> Dict[str, Any]:
        """原子四维全景连拍：一次切票连续抓取 全景主图(资金博弈+十档+50笔队列+大委托) + 净挂净撤 + F2分价表"""
        if not STOCK_CODE_RE.fullmatch(stock_code):
            raise L2AgentError("股票代码必须为 6 位数字", status_code=400)
        if not self.is_configured():
            raise L2AgentError("L2 视觉节点未配置或未启用", status_code=503)

        now = time.time()
        cached = self._panorama_cache.get(stock_code)
        if not force and cached and (now - cached["ts"]) < self._panorama_ttl:
            meta = dict(cached["meta"])
            meta["from_cache"] = True
            return {"ok": True, "meta": meta, "views": list(cached["images"].keys())}

        t0 = time.monotonic()
        try:
            async with self._agent_lock:
                async with httpx.AsyncClient(
                    timeout=max(18.0, settings.L2_AGENT_TIMEOUT_SECONDS)
                ) as client:
                    # 1. 切票并抓取全景主图（默认处于资金博弈 + 底部逐笔委托>=100万）
                    overview_png, headers = await self._raw_snap(
                        client, code=stock_code, region="full", force=True, wait_ms=1500
                    )
                    # 确保处于资金博弈（防止上次停在别的副图）
                    await self._post_action(
                        client, click_x=TDX_COORD_ZIJIN_BOYI[0], click_y=TDX_COORD_ZIJIN_BOYI[1]
                    )
                    await asyncio.sleep(0.35)
                    overview_png, _ = await self._raw_snap(client, code="raw", region="full")

                    # 2. 切到「净挂净撤」副图拍第 2 张
                    await self._post_action(
                        client, click_x=TDX_COORD_JINGGUA_CHE[0], click_y=TDX_COORD_JINGGUA_CHE[1]
                    )
                    await asyncio.sleep(0.45)
                    jgjs_png, _ = await self._raw_snap(client, code="raw", region="full")

                    # 切回「资金博弈」
                    await self._post_action(
                        client, click_x=TDX_COORD_ZIJIN_BOYI[0], click_y=TDX_COORD_ZIJIN_BOYI[1]
                    )
                    await asyncio.sleep(0.20)

                    # 3. 按 F2 抓取全天分价表，随后 Escape 返回原分时全景
                    await self._post_action(
                        client,
                        click_x=TDX_COORD_CHART_SAFE[0],
                        click_y=TDX_COORD_CHART_SAFE[1],
                        key="F2",
                    )
                    await asyncio.sleep(0.60)
                    price_vol_png, _ = await self._raw_snap(client, code="raw", region="full")
                    await self._post_action(client, key="Escape")
                    await asyncio.sleep(0.20)
        except L2AgentError:
            raise
        except Exception as exc:
            raise L2AgentError(f"四维全景连拍失败: {exc}", status_code=503) from exc

        latency_ms = int((time.monotonic() - t0) * 1000)
        ts_val = time.time()
        raw_title_encoded = headers.get("X-L2-Window-Title", "")
        meta = {
            "stock_code": stock_code,
            "captured_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "ts": ts_val,
            "latency_ms": latency_ms,
            "from_cache": False,
            "window_title": unquote(raw_title_encoded),
            "window_title_encoded": raw_title_encoded,
            "view_urls": {
                "overview": f"/api/v1/l2-agent/panorama/{stock_code}/overview?t={int(ts_val)}",
                "jgjs": f"/api/v1/l2-agent/panorama/{stock_code}/jgjs?t={int(ts_val)}",
                "price_vol": f"/api/v1/l2-agent/panorama/{stock_code}/price_vol?t={int(ts_val)}",
            },
        }
        self._panorama_cache[stock_code] = {
            "ts": ts_val,
            "meta": meta,
            "images": {
                "overview": overview_png,
                "jgjs": jgjs_png,
                "price_vol": price_vol_png,
            },
        }
        # 控制内存占用：最多缓存最近 12 只标的
        if len(self._panorama_cache) > 12:
            oldest_code = min(self._panorama_cache, key=lambda k: self._panorama_cache[k]["ts"])
            if oldest_code != stock_code:
                self._panorama_cache.pop(oldest_code, None)

        return {"ok": True, "meta": meta, "views": list(PANORAMA_VIEWS)}

    def get_cached_panorama_image(self, stock_code: str, view: str) -> Optional[bytes]:
        entry = self._panorama_cache.get(stock_code)
        if not entry:
            return None
        return entry["images"].get(view)

    async def capture_snapshot_json(
        self,
        stock_code: str,
        *,
        region: str = "full",
        force: bool = False,
        wait_ms: int = 1600,
    ) -> Dict[str, Any]:
        if not STOCK_CODE_RE.fullmatch(stock_code):
            raise L2AgentError("股票代码必须为 6 位数字", status_code=400)
        if region not in VALID_REGIONS:
            region = "full"
        if not self.is_configured():
            raise L2AgentError("L2 视觉节点未配置或未启用", status_code=503)

        params = {
            "code": stock_code,
            "region": region,
            "force": "true" if force else "false",
            "wait_ms": str(max(400, min(5000, wait_ms))),
            "fmt": "json",
        }
        try:
            async with self._agent_lock:
                async with httpx.AsyncClient(
                    timeout=settings.L2_AGENT_TIMEOUT_SECONDS
                ) as client:
                    resp = await client.get(
                        f"{self._base_url()}/snap",
                        params=params,
                        headers=self._headers(),
                    )
            if resp.status_code != 200:
                raise L2AgentError(
                    f"L2 视觉节点抓图失败 (HTTP {resp.status_code})",
                    status_code=502,
                )
            return resp.json()
        except L2AgentError:
            raise
        except Exception as exc:
            raise L2AgentError(f"连接 L2 视觉节点失败: {exc}", status_code=503) from exc

    async def fetch_full_day_big_orders(
        self,
        stock_code: str,
        *,
        min_amount_wan: float = 100.0,
        force: bool = False,
    ) -> Dict[str, Any]:
        """并发拉取全天 09:25-15:00 全部 3 秒分笔成交并拆解 4 时段大单与爆发扫货/砸盘簇"""
        if not STOCK_CODE_RE.fullmatch(stock_code):
            raise L2AgentError("股票代码必须为 6 位数字", status_code=400)

        cache_key = (stock_code, round(float(min_amount_wan), 1))
        now = time.time()
        cached = self._big_ticks_cache.get(cache_key)
        if not force and cached and (now - cached[0]) < self._big_ticks_ttl:
            return cached[1]

        prefix = "sh" if stock_code.startswith(("5", "6", "9")) else (
            "bj" if stock_code.startswith(("4", "8", "92")) else "sz"
        )
        symbol = f"{prefix}{stock_code}"
        all_rows: List[Dict[str, Any]] = []
        t0 = time.monotonic()

        try:
            async with httpx.AsyncClient(
                timeout=6.0,
                headers={"User-Agent": "Mozilla/5.0"},
            ) as client:
                async def _fetch_page(page_idx: int) -> List[Dict[str, Any]]:
                    url = (
                        f"https://stock.gtimg.cn/data/index.php"
                        f"?appn=detail&action=data&c={symbol}&p={page_idx}"
                    )
                    resp = await client.get(url)
                    if resp.status_code != 200 or not resp.text.strip():
                        return []
                    m = re.search(r'"([^"]+)"', resp.text)
                    if not m:
                        return []
                    rows: List[Dict[str, Any]] = []
                    for item in m.group(1).split("|"):
                        parts = item.split("/")
                        if len(parts) < 7:
                            continue
                        try:
                            rows.append({
                                "seq": int(parts[0]),
                                "time": parts[1],
                                "price": float(parts[2]),
                                "chg": float(parts[3]),
                                "vol": int(parts[4]),
                                "amt": float(parts[5]),
                                "side": parts[6],
                            })
                        except ValueError:
                            continue
                    return rows

                for base in range(0, 140, 20):
                    batch = await asyncio.gather(
                        *(_fetch_page(p) for p in range(base, base + 20)),
                        return_exceptions=True,
                    )
                    empty_count = 0
                    for chunk in batch:
                        if isinstance(chunk, list) and chunk:
                            all_rows.extend(chunk)
                        else:
                            empty_count += 1
                    if empty_count >= 5:
                        break
        except Exception as exc:
            logger.warning(f"Full-day tick fetch failed for {stock_code}: {exc}")

        # 去重按 seq 排序
        dedup = {r["seq"]: r for r in all_rows}
        ordered = [dedup[k] for k in sorted(dedup)]
        threshold_yuan = max(10.0, float(min_amount_wan)) * 10000.0
        big_ticks = [r for r in ordered if r["amt"] >= threshold_yuan]

        def _fmt_tick(r: Dict[str, Any]) -> Dict[str, Any]:
            return {
                "time": r["time"],
                "price": r["price"],
                "vol": r["vol"],
                "amt_wan": round(r["amt"] / 10000.0, 1),
                "side": r["side"],
                "side_label": "主买" if r["side"] == "B" else ("主卖" if r["side"] == "S" else "撮合"),
            }

        session_defs = [
            ("morning_open", "早盘竞价与前30分", "09:25:00", "10:00:00"),
            ("morning_mid", "上午盘中博弈", "10:00:00", "11:35:00"),
            ("afternoon_launch", "午后启动时段", "13:00:00", "14:00:00"),
            ("afternoon_close", "尾盘封板/兑现", "14:00:00", "15:05:00"),
        ]
        sessions: List[Dict[str, Any]] = []
        for key, label, lo, hi in session_defs:
            seg = [r for r in big_ticks if lo <= r["time"] < hi]
            buy_wan = round(sum(r["amt"] for r in seg if r["side"] == "B") / 10000.0, 1)
            sell_wan = round(sum(r["amt"] for r in seg if r["side"] == "S") / 10000.0, 1)
            match_wan = round(sum(r["amt"] for r in seg if r["side"] not in ("B", "S")) / 10000.0, 1)
            top3 = sorted(seg, key=lambda x: x["amt"], reverse=True)[:3]
            sessions.append({
                "key": key,
                "label": label,
                "range": f"{lo[:5]}-{hi[:5]}",
                "count": len(seg),
                "buy_wan": buy_wan,
                "sell_wan": sell_wan,
                "match_wan": match_wan,
                "net_wan": round(buy_wan - sell_wan, 1),
                "top_ticks": [_fmt_tick(x) for x in top3],
            })

        # 爆发扫货/砸盘簇识别（15秒内同向大单合计 >= 1000万）
        def _sec_of(tstr: str) -> int:
            try:
                h, m, s = tstr.split(":")
                return int(h) * 3600 + int(m) * 60 + int(s)
            except Exception:
                return 0

        clusters: List[Dict[str, Any]] = []
        directional = [r for r in big_ticks if r["side"] in ("B", "S") and r["time"] >= "09:30:00"]
        cur: List[Dict[str, Any]] = []
        for row in directional:
            if cur and row["side"] == cur[-1]["side"] and (_sec_of(row["time"]) - _sec_of(cur[-1]["time"])) <= 15:
                cur.append(row)
            else:
                if cur:
                    tot_wan = sum(x["amt"] for x in cur) / 10000.0
                    if tot_wan >= 1000.0:
                        clusters.append({
                            "start_time": cur[0]["time"],
                            "end_time": cur[-1]["time"],
                            "side": cur[0]["side"],
                            "side_label": "暴力扫货簇" if cur[0]["side"] == "B" else "集中砸盘簇",
                            "tick_count": len(cur),
                            "total_vol": sum(x["vol"] for x in cur),
                            "total_wan": round(tot_wan, 1),
                            "price_start": cur[0]["price"],
                            "price_end": cur[-1]["price"],
                        })
                cur = [row]
        if cur:
            tot_wan = sum(x["amt"] for x in cur) / 10000.0
            if tot_wan >= 1000.0:
                clusters.append({
                    "start_time": cur[0]["time"],
                    "end_time": cur[-1]["time"],
                    "side": cur[0]["side"],
                    "side_label": "暴力扫货簇" if cur[0]["side"] == "B" else "集中砸盘簇",
                    "tick_count": len(cur),
                    "total_vol": sum(x["vol"] for x in cur),
                    "total_wan": round(tot_wan, 1),
                    "price_start": cur[0]["price"],
                    "price_end": cur[-1]["price"],
                })
        clusters.sort(key=lambda c: c["total_wan"], reverse=True)

        total_buy_wan = round(sum(r["amt"] for r in big_ticks if r["side"] == "B") / 10000.0, 1)
        total_sell_wan = round(sum(r["amt"] for r in big_ticks if r["side"] == "S") / 10000.0, 1)
        top_by_amount = sorted(big_ticks, key=lambda x: x["amt"], reverse=True)[:40]

        result = {
            "stock_code": stock_code,
            "min_amount_wan": float(min_amount_wan),
            "fetch_ms": int((time.monotonic() - t0) * 1000),
            "total_ticks": len(ordered),
            "first_time": ordered[0]["time"] if ordered else None,
            "last_time": ordered[-1]["time"] if ordered else None,
            "big_count": len(big_ticks),
            "total_buy_wan": total_buy_wan,
            "total_sell_wan": total_sell_wan,
            "total_net_wan": round(total_buy_wan - total_sell_wan, 1),
            "sessions": sessions,
            "burst_clusters": clusters[:12],
            "top_ticks": [_fmt_tick(x) for x in top_by_amount],
            "chronological_ticks": [_fmt_tick(x) for x in big_ticks[-120:]],
        }
        self._big_ticks_cache[cache_key] = (now, result)
        return result

    async def _load_latest_limit_up(
        self, stock_code: str, db: Optional[AsyncSession]
    ) -> Optional[Dict[str, Any]]:
        if db is None:
            return None
        try:
            stmt = (
                select(LimitUpRecord)
                .where(LimitUpRecord.stock_code == stock_code)
                .order_by(desc(LimitUpRecord.trade_date), desc(LimitUpRecord.id))
                .limit(1)
            )
            rec = (await db.execute(stmt)).scalar_one_or_none()
            if not rec:
                return None
            return {
                "trade_date": rec.trade_date.isoformat() if rec.trade_date else None,
                "stock_name": rec.stock_name,
                "continuous_days": rec.continuous_limit_up_days,
                "is_final_sealed": rec.is_final_sealed,
                "limit_up_price": rec.limit_up_price,
                "seal_amount_wan": rec.seal_amount,
                "turnover_rate": rec.turnover_rate,
                "first_limit_up_time": (
                    rec.first_limit_up_time.strftime("%H:%M:%S")
                    if rec.first_limit_up_time
                    else None
                ),
                "open_count": rec.open_count,
                "reason_category": rec.reason_category,
                "limit_up_reason": rec.limit_up_reason,
            }
        except Exception as exc:
            logger.warning(f"Failed loading LimitUpRecord for {stock_code}: {exc}")
            return None

    def _build_ai_prompt_markdown(self, packet: Dict[str, Any]) -> str:
        code = packet["stock_code"]
        name = packet.get("stock_name") or code
        lines = [
            f"## 个股双源深度诊断数据包：{name} ({code})",
            f"- 生成时间：{packet['generated_at']}",
        ]

        price = packet.get("price") or {}
        if price:
            lp = price.get("last_price")
            pct = price.get("price_change_ratio_pct")
            turnover = price.get("turnover")
            lines.append(
                f"- 最新行情：现价 {lp} | 涨跌幅 {pct}% | 成交额 {_fmt_yuan(turnover)}"
            )

        auction = packet.get("auction") or {}
        if auction:
            lines.append(
                f"- 集合竞价：竞价价 {auction.get('auction_price')} ({auction.get('auction_pct')}%) | "
                f"竞价额 {_fmt_yuan(auction.get('auction_amount'))} | "
                f"未匹配 {auction.get('auction_unmatched')}手 | "
                f"竞昨比 {auction.get('auction_yesterday_ratio_pct')}% | "
                f"竞价换手 {auction.get('auction_turnover_pct')}%"
            )

        lu = packet.get("limit_up") or {}
        if lu:
            lines.append(
                f"- 最近涨停记录({lu.get('trade_date')})：{lu.get('continuous_days') or 1}板 | "
                f"{'封板' if lu.get('is_final_sealed') else '开板'} | 首封 {lu.get('first_limit_up_time') or '-'} | "
                f"开板 {lu.get('open_count') or 0}次 | 封单 {lu.get('seal_amount_wan')}万 | "
                f"题材 {lu.get('reason_category') or '-'}"
            )

        flow_items = packet.get("capital_flow_recent") or []
        if flow_items:
            latest = flow_items[-1]
            dt = latest.get("trade_date") or latest.get("date") or "最近"
            lines.append(
                f"- 最近资金流({dt})：主力净 {_fmt_yuan(latest.get('main_net'))} | "
                f"超大单净 {_fmt_yuan(latest.get('super_large_net'))} | "
                f"大单净 {_fmt_yuan(latest.get('large_net'))} | "
                f"散户净 {_fmt_yuan(latest.get('small_net'))}"
            )

        big_ticks = packet.get("full_day_big_orders") or {}
        if big_ticks.get("total_ticks"):
            lines.append(
                f"- 全天分笔大单（≥{big_ticks.get('min_amount_wan', 100):.0f}万，共 {big_ticks.get('big_count')} 笔 / {big_ticks.get('total_ticks')} 笔总分笔）："
                f"大单主买 {big_ticks.get('total_buy_wan')}万 | 大单主卖 {big_ticks.get('total_sell_wan')}万 | 净额 {big_ticks.get('total_net_wan'):+.1f}万"
            )
            for s in big_ticks.get("sessions") or []:
                top_str = "、".join(
                    f"{t['time']}@{t['price']}({t['amt_wan']}万{t['side']})"
                    for t in (s.get("top_ticks") or [])[:2]
                )
                lines.append(
                    f"  - {s['label']}({s['range']})：{s['count']}笔，买{s['buy_wan']}万/卖{s['sell_wan']}万(净{s['net_wan']:+.0f}万) {('TOP: ' + top_str) if top_str else ''}"
                )
            clusters = big_ticks.get("burst_clusters") or []
            if clusters:
                c_str = "；".join(
                    f"{c['start_time']}~{c['end_time']} {c['side_label']} {c['total_wan']}万({c['price_start']}→{c['price_end']})"
                    for c in clusters[:4]
                )
                lines.append(f"  - 关键15秒爆发簇：{c_str}")

        lhb = packet.get("dragon_tiger") or []
        if lhb:
            entry = lhb[0]
            buy_names = [
                f"{d.get('seat_tag') or ''}{d.get('name')}({_fmt_yuan(d.get('buy_value'))})"
                for d in (entry.get("buy_departments") or [])[:3]
            ]
            sell_names = [
                f"{d.get('seat_tag') or ''}{d.get('name')}({_fmt_yuan(d.get('sell_value'))})"
                for d in (entry.get("sell_departments") or [])[:3]
            ]
            lines.append(
                f"- 近期龙虎榜({entry.get('trade_date') or '最近'})：净额 {_fmt_yuan(entry.get('net_total'))} | "
                f"买前3：{'；'.join(buy_names) or '-'} | 卖前3：{'；'.join(sell_names) or '-'}"
            )

        l2 = packet.get("l2_agent") or {}
        if l2.get("online"):
            lines.append(
                f"- L2 实时视觉节点：在线（{l2.get('client_window') or '通达信'}），"
                f"四维全景接口 `/api/v1/l2-agent/panorama/{code}`，时间轴回放 `/api/v1/l2-agent/timeline/{code}`"
            )
        else:
            lines.append("- L2 实时视觉节点：当前离线或未开启")

        lines.append(
            "\n请结合上述全天分时段大单/爆发簇、结构化竞价/资金/龙虎榜席位指纹，以及 L2 四维全景（资金博弈+十档+50笔队列+大委托撤单+净挂净撤+F2分价表），"
            "完整拆解全天主力建仓/洗盘/扫板/出货节奏、封单真伪及次日博弈策略。"
        )
        return "\n".join(lines)

    async def build_analysis_packet(
        self,
        stock_code: str,
        *,
        db: Optional[AsyncSession] = None,
        include_image: bool = False,
        region: str = "full",
        force: bool = False,
    ) -> Dict[str, Any]:
        if not STOCK_CODE_RE.fullmatch(stock_code):
            raise L2AgentError("股票代码必须为 6 位数字", status_code=400)

        async def _safe_profile():
            if not hithink_finance_service.is_configured():
                return None
            return await hithink_finance_service.get_stock_profile_bundle(
                stock_code, force=force
            )

        async def _safe_flow():
            return await hithink_finance_service.get_stock_capital_flow(
                stock_code, days=5
            )

        async def _safe_intel():
            if not hithink_finance_service.is_configured():
                return None
            return await hithink_finance_service.get_stock_intel_bundle(
                stock_code, force=force
            )

        async def _safe_big_ticks():
            return await self.fetch_full_day_big_orders(
                stock_code, min_amount_wan=100.0, force=force
            )

        tasks = [
            self.get_status(),
            self._load_latest_limit_up(stock_code, db),
            _safe_profile(),
            _safe_flow(),
            _safe_intel(),
            _safe_big_ticks(),
        ]
        if include_image and self.is_configured():
            tasks.append(
                self.capture_snapshot_json(
                    stock_code, region=region, force=force
                )
            )

        results = await asyncio.gather(*tasks, return_exceptions=True)
        status_res = results[0] if not isinstance(results[0], Exception) else {"configured": self.is_configured(), "online": False}
        limit_up_res = results[1] if not isinstance(results[1], Exception) else None
        profile_res = results[2] if not isinstance(results[2], Exception) else None
        flow_res = results[3] if not isinstance(results[3], Exception) else None
        intel_res = results[4] if not isinstance(results[4], Exception) else None
        big_ticks_res = results[5] if not isinstance(results[5], Exception) else None
        snap_res = None
        if len(results) > 6 and not isinstance(results[6], Exception):
            snap_res = results[6]

        stock_name = (
            (limit_up_res or {}).get("stock_name")
            or ((profile_res or {}).get("auction") or {}).get("name")
            or ((profile_res or {}).get("valuation") or {}).get("name")
            or stock_code
        )

        flow_rows = []
        if isinstance(flow_res, dict):
            raw_items = flow_res.get("items") or flow_res.get("data") or []
            if isinstance(raw_items, list):
                flow_rows = raw_items[-5:]

        lhb_entries = []
        if isinstance(intel_res, dict):
            inst = intel_res.get("institution") or {}
            entries = inst.get("entries") or []
            if isinstance(entries, list):
                for e in entries[:2]:
                    copied = dict(e)
                    copied.setdefault("trade_date", inst.get("trade_date"))
                    lhb_entries.append(copied)

        packet: Dict[str, Any] = {
            "stock_code": stock_code,
            "stock_name": stock_name,
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "l2_agent": status_res,
            "snap_url": f"/api/v1/l2-agent/snap/{stock_code}?region={region}",
            "price": (profile_res or {}).get("price"),
            "auction": (profile_res or {}).get("auction"),
            "valuation": (profile_res or {}).get("valuation"),
            "abnormal_current": (profile_res or {}).get("abnormal_current") or [],
            "limit_up": limit_up_res,
            "capital_flow_recent": flow_rows,
            "full_day_big_orders": big_ticks_res,
            "dragon_tiger": lhb_entries,
            "anomalies": ((intel_res or {}).get("anomalies") or [])[:5],
        }
        if snap_res:
            packet["snapshot"] = {
                "latency_ms": snap_res.get("latency_ms"),
                "from_cache": snap_res.get("from_cache"),
                "diff_score": snap_res.get("diff_score"),
                "window_title": unquote(snap_res.get("window_title") or ""),
                "regions": snap_res.get("regions") or {},
            }

        packet["ai_prompt_markdown"] = self._build_ai_prompt_markdown(packet)
        return packet


def _fmt_yuan(val: Any) -> str:
    if val is None:
        return "-"
    try:
        num = float(val)
    except (TypeError, ValueError):
        return "-"
    if abs(num) >= 1e8:
        return f"{num / 1e8:.2f}亿"
    if abs(num) >= 1e4:
        return f"{num / 1e4:.1f}万"
    return f"{num:.0f}元"


l2_agent_service = L2AgentService()
