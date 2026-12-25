import asyncio
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.api.v1.hot_rank import build_market_breadth_distribution
from app.api.v1.watchlist import router as watchlist_router
from app.database import Base, get_db
from app.models.watchlist import WatchlistItem  # noqa: F401
from app.services.edge_tts_service import EdgeTtsService


class OptimizationBackendTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_async_engine(
            "sqlite+aiosqlite://",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        self.Session = async_sessionmaker(self.engine, expire_on_commit=False)
        asyncio.run(self._create_schema())

        app = FastAPI()
        app.include_router(watchlist_router, prefix="/api/v1/watchlist")

        async def override_get_db():
            async with self.Session() as session:
                yield session

        app.dependency_overrides[get_db] = override_get_db
        self.client = TestClient(app)

    def tearDown(self):
        asyncio.run(self.engine.dispose())

    async def _create_schema(self):
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    def test_edge_tts_prune_cache_evicts_expired_and_over_quota(self):
        with tempfile.TemporaryDirectory() as tmp:
            cache_dir = Path(tmp)
            old_file = cache_dir / "old.mp3"
            old_file.write_bytes(b"a" * 100)
            old_ts = time.time() - 10 * 86400
            os.utime(old_file, (old_ts, old_ts))

            fresh_file = cache_dir / "fresh.mp3"
            fresh_file.write_bytes(b"b" * 100)

            svc = EdgeTtsService(cache_dir=cache_dir, max_cache_age_days=7)
            stats = svc.prune_cache()
            self.assertEqual(stats["removed_files"], 1)
            self.assertFalse(old_file.exists())
            self.assertTrue(fresh_file.exists())

    def test_market_breadth_9_buckets(self):
        quotes = {
            "000001": {"change_pct": 10.0},
            "000002": {"change_pct": 6.5},
            "000003": {"change_pct": 3.5},
            "000004": {"change_pct": 1.2},
            "000005": {"change_pct": 0.0},
            "000006": {"change_pct": -1.5},
            "000007": {"change_pct": -4.0},
            "000008": {"change_pct": -7.2},
            "000009": {"change_pct": -10.0},
        }
        dist = build_market_breadth_distribution(quotes)
        self.assertEqual(dist["total_count"], 9)
        self.assertEqual(dist["up_count"], 4)
        self.assertEqual(dist["flat_count"], 1)
        self.assertEqual(dist["down_count"], 4)
        self.assertEqual([b["count"] for b in dist["buckets"]], [1, 1, 1, 1, 1, 1, 1, 1, 1])

    def test_watchlist_crud_and_quotes_enrichment(self):
        res = self.client.post(
            "/api/v1/watchlist",
            json={
                "stock_code": "002104",
                "stock_name": "恒宝股份",
                "group_name": "明日核心",
                "note": "量子金融前排",
                "source_page": "hot-rank",
            },
        )
        self.assertEqual(res.status_code, 200)
        self.assertEqual(res.json()["action"], "created")

        # Update same stock_code
        res2 = self.client.post(
            "/api/v1/watchlist",
            json={
                "stock_code": "002104",
                "stock_name": "恒宝股份",
                "group_name": "趋势波段",
                "note": "更新备注",
            },
        )
        self.assertEqual(res2.status_code, 200)
        self.assertEqual(res2.json()["action"], "updated")
        self.assertEqual(res2.json()["item"]["group_name"], "趋势波段")

        fake_quotes = {
            "002104": {
                "name": "恒宝股份",
                "price": 12.10,
                "pre_close": 11.00,
                "open": 11.55,
                "change_pct": 10.0,
                "turnover_rate": 8.5,
                "amount": 55000.0,
                "circulating_value": 80.5,
            }
        }
        fake_hot = {"stocks": [{"code": "002104", "rank": 4, "heat_score": 91.2, "board_count": 3}]}
        with patch("app.api.v1.watchlist.tencent_api.get_quotes_batch", new=AsyncMock(return_value=fake_quotes)), patch(
            "app.api.v1.watchlist.hot_rank_service.get_summary", new=AsyncMock(return_value=fake_hot)
        ):
            q_res = self.client.get("/api/v1/watchlist/quotes")
            self.assertEqual(q_res.status_code, 200)
            items = q_res.json()["items"]
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["open_change_pct"], 5.0)
            self.assertEqual(items[0]["hot_rank"], 4)
            self.assertEqual(items[0]["board_count"], 3)

        del_res = self.client.delete("/api/v1/watchlist/002104")
        self.assertEqual(del_res.status_code, 200)
        self.assertTrue(del_res.json()["deleted"])


if __name__ == "__main__":
    unittest.main()
