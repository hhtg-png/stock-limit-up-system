import unittest
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.v1.auction_monitor import router as auction_monitor_router
from app.services.auction_monitor_service import _estimate_seal_yuan, _limit_threshold_pct


class AuctionMonitorApiTests(unittest.TestCase):
    def setUp(self):
        app = FastAPI()
        app.include_router(auction_monitor_router, prefix="/api/v1/auction-monitor")
        self.client = TestClient(app)

    def test_helpers(self):
        self.assertEqual(_limit_threshold_pct("002086"), 9.5)
        self.assertEqual(_limit_threshold_pct("300308"), 19.5)
        self.assertEqual(_limit_threshold_pct("688835"), 19.5)
        self.assertAlmostEqual(_estimate_seal_yuan(10.0, 1000, 500000), 1000000.0)
        self.assertAlmostEqual(_estimate_seal_yuan(10.0, 0, 500000), 500000.0)

    def test_overview_ranking_and_capture_routes(self):
        fake_overview = {
            "configured": True,
            "active_date": "2026-12-25",
            "available_dates": ["2026-12-25", "2026-12-24", "2026-12-23"],
            "benchmark": [{"ticker": "002086", "name": "东方海洋", "auction_pct": 0.66, "tags": ["预制菜"]}],
            "red_zones": [{"trade_date": "2026-12-25", "direction": "up", "one_word_count": 3, "total_seal_yuan": 1e9, "items": []}],
            "green_zone": {"trade_date": "2026-12-25", "direction": "down", "one_word_count": 2, "total_seal_yuan": 5e8, "items": []},
        }
        with patch(
            "app.api.v1.auction_monitor.auction_monitor_service.get_overview",
            new=AsyncMock(return_value=fake_overview),
        ):
            r = self.client.get("/api/v1/auction-monitor/overview")
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json()["active_date"], "2026-12-25")
            self.assertEqual(len(r.json()["benchmark"]), 1)

        fake_ranking = {
            "tab": "yesterday_lhb",
            "trade_date": "2026-12-25",
            "count": 1,
            "items": [{"stock_code": "002086", "stock_name": "东方海洋", "auction_pct": 0.66, "has_lhb": True}],
        }
        with patch(
            "app.api.v1.auction_monitor.auction_monitor_service.get_ranking",
            new=AsyncMock(return_value=fake_ranking),
        ):
            r2 = self.client.get("/api/v1/auction-monitor/ranking", params={"tab": "yesterday_lhb"})
            self.assertEqual(r2.status_code, 200)
            self.assertEqual(r2.json()["items"][0]["stock_code"], "002086")

        with patch(
            "app.api.v1.auction_monitor.auction_monitor_service.capture_checkpoint",
            new=AsyncMock(return_value={"captured": 45, "checkpoint": "0925", "trade_date": "2026-12-25"}),
        ):
            r3 = self.client.post("/api/v1/auction-monitor/capture", params={"checkpoint": "0925"})
            self.assertEqual(r3.status_code, 200)
            self.assertEqual(r3.json()["captured"], 45)

        fake_ticks = {
            "stock_code": "002104",
            "stock_name": "恒宝股份",
            "pre_close": 10.0,
            "ticks": [
                {"time": "09:15:54", "price": 10.5, "pct": 5.0, "volume_hands": 1000, "amount_yuan": 1050000.0},
                {"time": "09:20:00", "price": 10.8, "pct": 8.0, "volume_hands": 2000, "amount_yuan": 2160000.0},
                {"time": "09:25:00", "price": 11.0, "pct": 10.0, "volume_hands": 3000, "amount_yuan": 3300000.0},
            ],
            "checkpoints": {
                "0915": {"time": "09:15:54", "price": 10.5, "pct": 5.0, "amount_yuan": 1050000.0},
                "0920": {"time": "09:20:00", "price": 10.8, "pct": 8.0, "amount_yuan": 2160000.0},
                "0925": {"time": "09:25:00", "price": 11.0, "pct": 10.0, "amount_yuan": 3300000.0},
            },
        }
        with patch(
            "app.api.v1.auction_monitor.auction_monitor_service.fetch_stock_auction_ticks",
            new=AsyncMock(return_value=fake_ticks),
        ):
            r4 = self.client.get("/api/v1/auction-monitor/ticks/002104")
            self.assertEqual(r4.status_code, 200)
            self.assertEqual(len(r4.json()["ticks"]), 3)
            self.assertEqual(r4.json()["checkpoints"]["0920"]["pct"], 8.0)

        with patch(
            "app.api.v1.auction_monitor.auction_monitor_service.backfill_ticks_to_checkpoints",
            new=AsyncMock(return_value={"trade_date": "2026-12-25", "stocks_processed": 40, "rows_saved": 120}),
        ):
            r5 = self.client.post("/api/v1/auction-monitor/backfill-ticks")
            self.assertEqual(r5.status_code, 200)
            self.assertEqual(r5.json()["rows_saved"], 120)

    def test_get_overview_service_with_tick_enrichment(self):
        import asyncio
        from app.services.auction_monitor_service import AuctionMonitorService

        svc = AuctionMonitorService()
        fake_universe = {
            "active_date": "2026-12-25",
            "prev_date": "2026-12-24",
            "lhb_date": "2026-12-25",
            "rows": {
                "002104": {
                    "stock_code": "002104",
                    "stock_name": "恒宝股份",
                    "is_auction_limit_up": True,
                    "is_auction_limit_down": False,
                    "warn_types_list": ["68710"],
                    "auction_pct": 10.0,
                    "auction_amount": 2.8e8,
                    "seal_amount_yuan": 2.8e8,
                    "seal_0915": None,
                    "seal_0920": None,
                    "seal_0925": 2.8e8,
                },
                "000999": {
                    "stock_code": "000999",
                    "stock_name": "跌停测试",
                    "is_auction_limit_up": False,
                    "is_auction_limit_down": True,
                    "warn_types_list": ["68711"],
                    "auction_pct": -10.0,
                    "auction_amount": 1.2e7,
                    "seal_amount_yuan": 5.0e7,
                    "seal_0915": None,
                    "seal_0920": None,
                    "seal_0925": 5.0e7,
                },
            },
        }
        fake_tick = {
            "stock_code": "002104",
            "ticks": [],
            "checkpoints": {
                "0915": {"amount_yuan": 1.2e7, "pct": 10.0},
                "0920": {"amount_yuan": 2.1e7, "pct": 10.0},
                "0925": {"amount_yuan": 2.8e8, "pct": 10.0},
            },
        }
        async def _run():
            out = await svc.get_overview(None)
            self.assertEqual(len(out["red_zones"]), 1)
            self.assertEqual(len(out["red_zones"][0]["items"]), 1)
            self.assertEqual(len(out["green_zone"]["items"]), 1)
            # Background tick enrichment runs non-blockingly and populates 09:15/09:20
            if svc._bg_enrich_task is not None:
                await svc._bg_enrich_task
            out2 = await svc.get_overview(None)
            self.assertTrue(out2["red_zones"][0]["has_checkpoints"])
            self.assertEqual(out2["red_zones"][0]["items"][0]["seal_0915"], 1.2e7)
            self.assertEqual(out2["red_zones"][0]["items"][0]["seal_0920"], 2.1e7)
            self.assertTrue(out2["green_zone"]["has_checkpoints"])

        with (
            patch.object(
                svc,
                "_resolve_active_and_prev_dates",
                new=AsyncMock(return_value=("2026-12-25", ["2026-12-25"], "2026-12-24", ["2026-12-25", "2026-12-24"])),
            ),
            patch.object(svc, "_get_daily_universe", new=AsyncMock(return_value=fake_universe)),
            patch.object(svc, "fetch_stock_auction_ticks", new=AsyncMock(return_value=fake_tick)),
            patch("app.services.auction_monitor_service.hithink_finance_service.is_configured", return_value=False),
        ):
            asyncio.run(_run())

    def test_red_zone_sorts_by_current_seal_not_0915(self):
        import asyncio
        from app.services.auction_monitor_service import AuctionMonitorService

        svc = AuctionMonitorService()
        fake_universe = {
            "active_date": "2026-12-29",
            "prev_date": "2026-12-28",
            "lhb_date": "2026-12-29",
            "rows": {
                "000001": {
                    "stock_code": "000001",
                    "stock_name": "虚假试盘撤单",
                    "is_auction_limit_up": True,
                    "is_auction_limit_down": False,
                    "had_up_seal": True,
                    "warn_types_list": ["68710"],
                    "auction_pct": 10.0,
                    "auction_amount": 5e7,
                    "seal_0915": 1.5e9,
                    "seal_0920": 3e7,
                    "seal_0925": 2e7,
                },
                "000002": {
                    "stock_code": "000002",
                    "stock_name": "真抢筹封死",
                    "is_auction_limit_up": True,
                    "is_auction_limit_down": False,
                    "had_up_seal": True,
                    "warn_types_list": ["68710"],
                    "auction_pct": 10.0,
                    "auction_amount": 6e7,
                    "seal_0915": 5e7,
                    "seal_0920": 4e8,
                    "seal_0925": 8e8,
                },
            },
        }
        with (
            patch.object(
                svc,
                "_resolve_active_and_prev_dates",
                new=AsyncMock(return_value=("2026-12-29", ["2026-12-29"], "2026-12-28", ["2026-12-29", "2026-12-28"])),
            ),
            patch.object(svc, "_get_daily_universe", new=AsyncMock(return_value=fake_universe)),
            patch("app.services.auction_monitor_service.hithink_finance_service.is_configured", return_value=False),
        ):
            out = asyncio.run(svc.get_overview(None))
            codes = [x["stock_code"] for x in out["red_zones"][0]["items"]]
            self.assertEqual(codes, ["000002", "000001"])


if __name__ == "__main__":
    unittest.main()
