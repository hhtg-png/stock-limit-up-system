import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.v1.dragon_tiger import router as dragon_tiger_router
from app.services.hithink_finance_service import (
    HiThinkFinanceError,
    HiThinkFinanceService,
    detect_notice_risk_keywords,
    from_thscode,
    to_thscode,
)


class DragonTigerApiTests(unittest.TestCase):
    def setUp(self):
        app = FastAPI()
        app.include_router(dragon_tiger_router, prefix="/api/v1/dragon-tiger")
        self.client = TestClient(app)

    def test_thscode_conversion_and_risk_keywords(self):
        self.assertEqual(to_thscode("002407"), "002407.SZ")
        self.assertEqual(to_thscode("300308"), "300308.SZ")
        self.assertEqual(to_thscode("600519"), "600519.SH")
        self.assertEqual(to_thscode("688835"), "688835.SH")
        self.assertEqual(to_thscode("830799"), "830799.BJ")
        self.assertEqual(to_thscode("002407.SZ"), "002407.SZ")
        self.assertEqual(from_thscode("002407.SZ"), "002407")
        self.assertEqual(from_thscode("600519"), "600519")

        self.assertIn("减持", detect_notice_risk_keywords("关于控股股东减持股份预披露公告"))
        self.assertIn("风险提示", detect_notice_risk_keywords("股票交易异常波动及风险提示公告"))
        self.assertEqual(detect_notice_risk_keywords("关于召开2026年第一次临时股东大会的通知"), [])

    def test_status_telemetry_and_core_routes(self):
        with patch("app.api.v1.dragon_tiger.hithink_finance_service.is_configured", return_value=True):
            res = self.client.get("/api/v1/dragon-tiger/status")
            self.assertEqual(res.status_code, 200)
            body = res.json()
            self.assertTrue(body["configured"])
            self.assertIn("telemetry", body)
            self.assertIn("cache_hit_rate", body["telemetry"])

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

    def test_department_and_new_routes(self):
        with (
            patch(
                "app.api.v1.dragon_tiger.hithink_finance_service.get_department_classic_record",
                new=AsyncMock(return_value={"data": {"department_name": "拉萨团结路", "classic_record": {"name": "多氟多"}}, "cache_hit": True}),
            ),
            patch(
                "app.api.v1.dragon_tiger.hithink_finance_service.get_department_history",
                new=AsyncMock(return_value={"data": {"item": [{"thscode": "002407.SZ", "name": "多氟多", "net_buy_amount": 50000000}]}, "cache_hit": True}),
            ),
        ):
            res = self.client.get("/api/v1/dragon-tiger/department/THS123")
            self.assertEqual(res.status_code, 200)
            body = res.json()
            self.assertEqual(body["classic"]["department_name"], "拉萨团结路")
            self.assertEqual(len(body["history"]["item"]), 1)

        with patch(
            "app.api.v1.dragon_tiger.hithink_finance_service.get_skyrocket_list",
            new=AsyncMock(return_value={"data": {"item": [{"ticker": "002407", "rank": 1, "rank_change": 15}]}, "cache_hit": False}),
        ):
            res = self.client.get("/api/v1/dragon-tiger/skyrocket", params={"period": "hour"})
            self.assertEqual(res.status_code, 200)
            self.assertEqual(res.json()["data"]["item"][0]["ticker"], "002407")

        with patch(
            "app.api.v1.dragon_tiger.hithink_finance_service.get_notice_detail",
            new=AsyncMock(return_value={"data": {"seq": "999", "title": "业绩预告", "summary": {"items": []}}, "cache_hit": True}),
        ):
            res = self.client.get("/api/v1/dragon-tiger/notice/999")
            self.assertEqual(res.status_code, 200)
            self.assertEqual(res.json()["data"]["seq"], "999")

    def test_anomaly_code_3002_graceful_fallback(self):
        svc = HiThinkFinanceService()
        with patch.object(
            svc,
            "_request",
            new=AsyncMock(side_effect=HiThinkFinanceError("暂无当日异动快照", status_code=502, api_code=3002)),
        ):
            res = asyncio.run(svc.get_anomaly_analysis_list())
            self.assertFalse(res["data"]["available"])
            self.assertEqual(res["data"]["item"], [])

    def test_archive_hit_consumes_zero_api_calls(self):
        svc = HiThinkFinanceService()
        fake_archive = ("2026-12-20", {"trade_date": "2026-12-20", "board_type": "all", "stock_items": [{"ticker": "600519"}]})
        with patch.object(svc, "_read_db_archive", new=AsyncMock(return_value=fake_archive)):
            res = asyncio.run(svc.get_dragon_tiger_list(board_type="all", trade_date="2026-12-20"))
            self.assertEqual(res["source"], "archive")
            self.assertEqual(res["data"]["stock_items"][0]["ticker"], "600519")
            telemetry = svc.get_telemetry()
            self.assertEqual(telemetry["api_calls_today"], 0)
            self.assertEqual(telemetry["db_hits_today"], 1)
            self.assertEqual(telemetry["cache_hit_rate"], 100.0)

    def test_stock_intel_bundle_partial_failure_resilience(self):
        svc = HiThinkFinanceService()
        with (
            patch.object(svc, "get_anomaly_analysis_stock", new=AsyncMock(return_value={"data": {"item": [{"tag_name": "涨停"}], "available": True}})),
            patch.object(svc, "get_stock_notices", new=AsyncMock(return_value={"data": {"items": [{"seq": "1", "title": "风险提示公告", "is_risk": True}]}})),
            patch.object(svc, "get_stock_timeline_news", new=AsyncMock(side_effect=HiThinkFinanceError("timeout", status_code=504))),
            patch.object(svc, "get_hot_stock_rank_trend", new=AsyncMock(return_value={"data": {"item": [{"date": "2026-12-25", "rank": 8}]}})),
            patch.object(svc, "get_stock_institution_detail", new=AsyncMock(return_value={"data": {"stock_name": "多氟多", "records": []}})),
        ):
            bundle = asyncio.run(svc.get_stock_intel_bundle("002407"))
            self.assertEqual(bundle["stock_code"], "002407")
            self.assertEqual(len(bundle["anomalies"]), 1)
            self.assertEqual(len(bundle["notices"]), 1)
            self.assertEqual(bundle["timeline"], [])
            self.assertIn("timeline", bundle["errors"])
            self.assertEqual(len(bundle["rank_trend"]), 1)

    def test_watchlist_notice_scan_detects_risks(self):
        svc = HiThinkFinanceService()
        mock_notices = {
            "data": {
                "items": [
                    {"seq": "101", "title": "关于股东减持计划的公告", "date": "2026-12-26", "time": "18:00:00", "risk_keywords": ["减持"], "is_risk": True},
                    {"seq": "102", "title": "董事会决议公告", "date": "2026-12-26", "time": "17:00:00", "risk_keywords": [], "is_risk": False},
                ]
            }
        }
        with patch.object(svc, "get_stock_notices", new=AsyncMock(return_value=mock_notices)):
            res = asyncio.run(svc.scan_watchlist_notices(["002407"], days=3))
            self.assertEqual(res["scanned_count"], 1)
            self.assertEqual(res["risk_count"], 1)
            self.assertEqual(res["risk_items"][0]["seq"], "101")

    def test_merge_eastmoney_lhb_seats_handles_duplicate_institutions(self):
        ths_entry = {
            "range_days": 1,
            "buy_departments": [
                {"name": "国信证券股份有限公司浙江互联网分公司", "department_id": "Q11D4B419D"},
            ],
            "sell_departments": [
                {"name": "机构专用", "department_id": "THS59"},
                {"name": "机构专用", "department_id": "THS59"},
            ],
        }
        em_buy = [
            {
                "OPERATEDEPT_NAME": "国信证券股份有限公司浙江互联网分公司",
                "EXPLANATION": "日换手率达到20%的前5只证券",
                "ACCUM_AMOUNT": 4736149078,
                "BUY": 108544531.98,
                "SELL": 57975637.0,
                "NET": 50568894.98,
                "TOTAL_BUYRIO": 0.0229,
                "TOTAL_SELLRIO": 0.0122,
                "RISE_PROBABILITY_3DAY": 30.3,
            }
        ]
        em_sell = [
            {
                "OPERATEDEPT_NAME": "机构专用",
                "EXPLANATION": "日换手率达到20%的前5只证券",
                "BUY": 0,
                "SELL": 88948811.98,
                "NET": -88948811.98,
                "TOTAL_BUYRIO": 0,
                "TOTAL_SELLRIO": 0.0188,
            },
            {
                "OPERATEDEPT_NAME": "机构专用",
                "EXPLANATION": "日换手率达到20%的前5只证券",
                "BUY": 17609564.0,
                "SELL": 69791585.0,
                "NET": -52182021.0,
                "TOTAL_BUYRIO": 0.0037,
                "TOTAL_SELLRIO": 0.0147,
            },
        ]
        merged = HiThinkFinanceService._merge_lhb_seats(ths_entry, em_buy, em_sell)
        self.assertEqual(merged["explanation"], "日换手率达到20%的前5只证券")
        self.assertAlmostEqual(merged["buy_departments"][0]["buy_value"], 108544531.98)
        self.assertAlmostEqual(merged["buy_departments"][0]["net_value"], 50568894.98)
        self.assertAlmostEqual(merged["sell_departments"][0]["sell_value"], 88948811.98)
        self.assertAlmostEqual(merged["sell_departments"][1]["sell_value"], 69791585.0)
        self.assertAlmostEqual(merged["buy_total"], 108544531.98)
        self.assertAlmostEqual(merged["sell_total"], 88948811.98 + 69791585.0)
        self.assertEqual(merged["buy_departments"][0]["seat_tag"], "浙江活跃")
        self.assertEqual(merged["sell_departments"][0]["seat_tag"], "机构专用")

    def test_seat_nicknames_and_chip_structure(self):
        from app.services.lhb_seat_tags import classify_chip_structure, tag_department_seat

        self.assertEqual(tag_department_seat("中国银河证券股份有限公司大连黄河路证券营业部")["seat_tag"], "陈小群")
        self.assertEqual(tag_department_seat("东方财富证券股份有限公司拉萨团结路第一证券营业部")["seat_category"], "retail")
        self.assertEqual(tag_department_seat("中国国际金融股份有限公司上海分公司")["seat_category"], "quant")

        tags_resonance = classify_chip_structure(
            [{"name": "中国银河证券股份有限公司大连黄河路证券营业部"}],
            [{"name": "机构专用"}],
            org_net_value=50_000_000,
            org_buy_num=2,
            hot_money_net_value=30_000_000,
        )
        self.assertTrue(any(t["label"] == "机构+游资共振" for t in tags_resonance))

        tags_lasa = classify_chip_structure(
            [
                {"name": "东方财富证券股份有限公司拉萨团结路第一证券营业部"},
                {"name": "东方财富证券股份有限公司拉萨金融城南环路证券营业部"},
            ],
            [{"name": "机构专用"}],
            org_net_value=-50_000_000,
        )
        self.assertTrue(any("拉萨接盘" in t["label"] for t in tags_lasa))

    def test_stock_profile_and_financials_routes(self):
        with (
            patch("app.api.v1.dragon_tiger.hithink_finance_service.is_configured", return_value=True),
            patch(
                "app.api.v1.dragon_tiger.hithink_finance_service.get_stock_profile_bundle",
                new=AsyncMock(return_value={
                    "stock_code": "002086",
                    "price": {"last_price": 7.06, "price_change_ratio_pct": -7.23},
                    "auction": {"auction_pct": 0.66, "auction_amount": 96658476},
                    "valuation": {"pe_ttm": -120.04, "pb_mrq": 11.31},
                    "abnormal_current": [],
                    "abnormal_history": [],
                    "lhb_marks": [{"trade_date": "2026-12-25", "net_value": -248627328}],
                    "errors": {},
                }),
            ),
            patch(
                "app.api.v1.dragon_tiger.hithink_finance_service.get_stock_financials_bundle",
                new=AsyncMock(return_value={
                    "stock_code": "002086",
                    "period": "quarterly",
                    "highlights": {"report": "2026-3", "revenue_yoy": 0.37, "roe": -4.72},
                    "income_trend": [{"label": "2026Q3", "operating_income": 246872577}],
                    "errors": {},
                }),
            ),
            patch(
                "app.api.v1.dragon_tiger.hithink_finance_service.get_stock_capital_flow",
                new=AsyncMock(return_value={"stock_code": "002086", "items": [{"date": "2026-12-25", "main_net": -568176320}], "summary": {}}),
            ),
        ):
            r1 = self.client.get("/api/v1/dragon-tiger/stock/002086/profile")
            self.assertEqual(r1.status_code, 200)
            self.assertEqual(r1.json()["price"]["last_price"], 7.06)
            self.assertEqual(len(r1.json()["lhb_marks"]), 1)

            r2 = self.client.get("/api/v1/dragon-tiger/stock/002086/financials")
            self.assertEqual(r2.status_code, 200)
            self.assertEqual(r2.json()["highlights"]["report"], "2026-3")

            r3 = self.client.get("/api/v1/dragon-tiger/stock/002086/capital-flow")
            self.assertEqual(r3.status_code, 200)
            self.assertEqual(len(r3.json()["items"]), 1)


if __name__ == "__main__":
    unittest.main()
