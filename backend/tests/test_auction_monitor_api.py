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


if __name__ == "__main__":
    unittest.main()
