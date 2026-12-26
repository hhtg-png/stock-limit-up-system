import unittest
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.v1.dragon_tiger import router as dragon_tiger_router
from app.services.hithink_finance_service import HiThinkFinanceError, to_thscode


class DragonTigerApiTests(unittest.TestCase):
    def setUp(self):
        app = FastAPI()
        app.include_router(dragon_tiger_router, prefix="/api/v1/dragon-tiger")
        self.client = TestClient(app)

    def test_to_thscode_conversion(self):
        self.assertEqual(to_thscode("002407"), "002407.SZ")
        self.assertEqual(to_thscode("300308"), "300308.SZ")
        self.assertEqual(to_thscode("600519"), "600519.SH")
        self.assertEqual(to_thscode("688835"), "688835.SH")
        self.assertEqual(to_thscode("830799"), "830799.BJ")
        self.assertEqual(to_thscode("002407.SZ"), "002407.SZ")

    def test_status_and_routes(self):
        with patch("app.api.v1.dragon_tiger.hithink_finance_service.is_configured", return_value=True):
            res = self.client.get("/api/v1/dragon-tiger/status")
            self.assertEqual(res.status_code, 200)
            self.assertTrue(res.json()["configured"])

        fake_list = {
            "data": {"board_type": "all", "trade_date": "2026-12-25", "count": 1, "stock_items": [{"ticker": "002407"}]},
            "cache_hit": False,
        }
        with patch(
            "app.api.v1.dragon_tiger.hithink_finance_service.get_dragon_tiger_list",
            new=AsyncMock(return_value=fake_list),
        ):
            r = self.client.get("/api/v1/dragon-tiger/list", params={"board_type": "all"})
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json()["data"]["stock_items"][0]["ticker"], "002407")

        with patch(
            "app.api.v1.dragon_tiger.hithink_finance_service.get_dragon_tiger_list",
            new=AsyncMock(side_effect=HiThinkFinanceError("未配置 Key", status_code=503)),
        ):
            r_err = self.client.get("/api/v1/dragon-tiger/list")
            self.assertEqual(r_err.status_code, 503)


if __name__ == "__main__":
    unittest.main()
