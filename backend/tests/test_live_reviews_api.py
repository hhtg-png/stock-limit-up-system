import asyncio
import unittest
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.api.v1.live_reviews import router as live_reviews_router
from app.database import Base, get_db
from app.models.live_review import LiveStreamSummary  # noqa: F401


class LiveReviewsApiTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_async_engine(
            "sqlite+aiosqlite://",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
        self.Session = async_sessionmaker(self.engine, expire_on_commit=False)
        asyncio.run(self._create_schema())

        app = FastAPI()
        app.include_router(live_reviews_router, prefix="/api/v1/live-reviews")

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

    def test_upsert_list_search_dates_and_delete(self):
        payload = {
            "anchor_name": "陆家嘴徐哥",
            "live_date": "2026-12-24",
            "title": "地量低九叠加美股休市，情绪先于指数回暖",
            "overview": "成交缩至1.2万亿地量低九，明日美股休市存在反攻预期。",
            "index_view": "地量1.2万亿且走出低九，短线具备小反弹基础。",
            "sentiment_view": "情绪已经先于指数回暖，除个别砸盘标的外接力承接尚可。",
            "next_day_plan": "重点观察前排核心换手承接，不追高杂毛。",
            "risk_warning": "警惕游资集中兑现导致的核按钮风险。",
            "sectors": [
                {
                    "name": "商业航天",
                    "attitude": "看多",
                    "summary": "回流力度强，前排辨识度高。",
                    "stocks": ["航天动力", "中国卫星"],
                }
            ],
            "stocks": [
                {
                    "name": "豆浆机概念核心",
                    "code": "",
                    "attitude": "谨慎",
                    "summary": "龙虎榜被大游资集中砸盘，短线承压。",
                }
            ],
            "key_quotes": ["今天出了一个地量的低九，明天还是有所期待。"],
            "raw_markdown": "# 陆家嘴徐哥 2026-12-24 直播复盘\n\n地量低九。",
            "source_files": ["陆家嘴徐哥_2026-12-24_22-02-05_000.txt"],
            "transcript_chars": 16500,
            "model_name": "antigravity",
        }

        res = self.client.post("/api/v1/live-reviews", json=payload)
        self.assertEqual(res.status_code, 200)
        body = res.json()
        self.assertEqual(body["action"], "created")
        self.assertEqual(body["item"]["anchor_name"], "陆家嘴徐哥")
        self.assertEqual(body["item"]["live_date"], "2026-12-24")
        created_id = body["item"]["id"]

        # Upsert same anchor + date updates existing row
        payload["overview"] = "更新后的核心总览"
        res_update = self.client.post("/api/v1/live-reviews", json=payload)
        self.assertEqual(res_update.status_code, 200)
        self.assertEqual(res_update.json()["action"], "updated")
        self.assertEqual(res_update.json()["item"]["id"], created_id)
        self.assertEqual(res_update.json()["item"]["overview"], "更新后的核心总览")

        # Anchors & dates
        anchors = self.client.get("/api/v1/live-reviews/anchors").json()
        self.assertEqual(len(anchors["items"]), 1)
        self.assertEqual(anchors["items"][0]["count"], 1)

        dates = self.client.get("/api/v1/live-reviews/dates", params={"anchor_name": "陆家嘴徐哥"}).json()
        self.assertEqual(dates["dates"], ["2026-12-24"])

        # Latest & by-date
        latest = self.client.get("/api/v1/live-reviews/latest", params={"anchor_name": "陆家嘴徐哥"}).json()
        self.assertEqual(latest["item"]["id"], created_id)

        by_date = self.client.get("/api/v1/live-reviews/2026-12-24", params={"anchor_name": "陆家嘴徐哥"}).json()
        self.assertEqual(by_date["item"]["id"], created_id)

        # Keyword search
        found = self.client.get("/api/v1/live-reviews", params={"keyword": "低九"}).json()
        self.assertEqual(found["total"], 1)
        not_found = self.client.get("/api/v1/live-reviews", params={"keyword": "不存在的词"}).json()
        self.assertEqual(not_found["total"], 0)

        # Delete
        deleted = self.client.delete(f"/api/v1/live-reviews/{created_id}")
        self.assertEqual(deleted.status_code, 200)
        self.assertTrue(deleted.json()["deleted"])
        missing = self.client.get("/api/v1/live-reviews/2026-12-24")
        self.assertEqual(missing.status_code, 404)

    def test_write_token_guard_when_configured(self):
        payload = {
            "anchor_name": "陆家嘴徐哥",
            "live_date": "2026-12-25",
            "overview": "测试鉴权",
        }
        with patch("app.api.v1.live_reviews.settings.LIVE_REVIEW_PUSH_TOKEN", "secret-token"):
            denied = self.client.post("/api/v1/live-reviews", json=payload)
            self.assertEqual(denied.status_code, 403)

            allowed = self.client.post(
                "/api/v1/live-reviews",
                json=payload,
                headers={"X-Live-Review-Token": "secret-token"},
            )
            self.assertEqual(allowed.status_code, 200)


if __name__ == "__main__":
    unittest.main()
