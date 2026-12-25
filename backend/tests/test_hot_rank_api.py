import unittest
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.v1.hot_rank import router as hot_rank_router
from app.services.hot_rank_service import aggregate_hot_rank_snapshot


class HotRankTests(unittest.TestCase):
    def test_aggregate_multi_source_scores_and_consensus(self):
        source_rows = {
            "ths_1h": [
                {
                    "code": "002242",
                    "name": "九阳股份",
                    "rank": 2,
                    "change_pct": 10.02,
                    "raw_score": 500000,
                    "rank_change": 1,
                    "concepts": ["小家电", "羊字辈"],
                    "popularity_tag": "持续上榜",
                },
                {
                    "code": "300308",
                    "name": "中际旭创",
                    "rank": 50,
                    "change_pct": 11.2,
                    "raw_score": 120000,
                    "rank_change": -5,
                    "concepts": ["CPO"],
                },
            ],
            "ths_24h": [
                {
                    "code": "002242",
                    "name": "九阳股份",
                    "rank": 3,
                    "change_pct": 10.02,
                    "raw_score": 800000,
                    "rank_change": 0,
                    "concepts": ["小家电"],
                },
            ],
            "eastmoney": [
                {
                    "code": "SZ002242",
                    "name": "九阳股份",
                    "rank": 4,
                    "change_pct": 10.02,
                    "rank_change": -1,
                },
                {
                    "code": "SZ300308",
                    "name": "中际旭创",
                    "rank": 2,
                    "change_pct": 11.2,
                    "rank_change": 10,
                },
            ],
            "xueqiu": [
                {
                    "code": "SZ002242",
                    "name": "九阳股份",
                    "rank": 1,
                    "change_pct": 10.02,
                    "raw_score": 9999,
                    "rank_change": 2,
                },
            ],
        }
        concepts = [
            {"rank": 1, "code": "885343", "name": "稀土永磁", "change_pct": 1.25, "hot_tag": "5天4次上榜"},
            {"rank": 2, "code": "885800", "name": "数字货币", "change_pct": 3.80, "hot_tag": "连续3天上榜"},
        ]
        source_status = {
            "ths_1h": {"ok": True, "count": 2, "error": ""},
            "ths_24h": {"ok": True, "count": 1, "error": ""},
            "eastmoney": {"ok": True, "count": 2, "error": ""},
            "xueqiu": {"ok": True, "count": 1, "error": ""},
        }

        result = aggregate_hot_rank_snapshot(source_rows, concepts, source_status, generated_at="2026-12-25 12:30:00")

        self.assertEqual(result["kpi"]["total_stocks"], 2)
        self.assertEqual(result["kpi"]["full_coverage_count"], 1)
        self.assertEqual(result["kpi"]["resonance_count"], 1)
        # 002242 (+10.02% main board) is limit-up; 300308 (+11.2% ChiNext 20cm) is NOT limit-up
        self.assertEqual(result["kpi"]["limit_up_count"], 1)

        top = result["stocks"][0]
        self.assertEqual(top["code"], "002242")
        self.assertEqual(top["board_count"], 4)
        self.assertEqual(top["heat_score"], 100.0)
        self.assertEqual(top["best_rank"], 1)
        self.assertTrue(top["is_limit_up"])
        self.assertGreater(top["consensus_score"], 90)

        second = result["stocks"][1]
        self.assertEqual(second["code"], "300308")
        self.assertEqual(second["board_count"], 2)
        self.assertFalse(second["is_limit_up"])
        # Big rank disagreement (50 vs 2 -> std 24 -> consensus 40)
        self.assertLess(second["consensus_score"], 50)

        # Concept change_rank assigned properly
        by_code = {c["code"]: c for c in result["concepts"]}
        self.assertEqual(by_code["885800"]["change_rank"], 1)
        self.assertEqual(by_code["885343"]["change_rank"], 2)

    def test_hot_rank_api_endpoint(self):
        app = FastAPI()
        app.include_router(hot_rank_router, prefix="/api/v1/hot-rank")
        client = TestClient(app)

        fake_payload = {"generated_at": "2026-12-25 12:30:00", "kpi": {"total_stocks": 0}, "stocks": [], "concepts": []}
        with patch("app.api.v1.hot_rank.hot_rank_service.get_summary", new=AsyncMock(return_value=fake_payload)):
            resp = client.get("/api/v1/hot-rank/summary")
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.json()["kpi"]["total_stocks"], 0)


if __name__ == "__main__":
    unittest.main()
