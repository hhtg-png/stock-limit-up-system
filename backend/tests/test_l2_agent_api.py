import unittest
from unittest.mock import AsyncMock, patch

from app.services.l2_agent_service import L2AgentError, L2AgentService


class L2AgentServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_status_when_disabled(self):
        svc = L2AgentService()
        with patch("app.services.l2_agent_service.settings") as mock_settings:
            mock_settings.L2_AGENT_ENABLED = False
            mock_settings.L2_AGENT_URL = "http://127.0.0.1:8123"
            mock_settings.L2_AGENT_TOKEN = None
            res = await svc.get_status()
            self.assertFalse(res["configured"])
            self.assertFalse(res["online"])

    async def test_capture_rejects_invalid_stock_code(self):
        svc = L2AgentService()
        with self.assertRaises(L2AgentError) as ctx:
            await svc.capture_snapshot_png("INVALID")
        self.assertEqual(ctx.exception.status_code, 400)

    async def test_capture_requires_configured_agent(self):
        svc = L2AgentService()
        with patch("app.services.l2_agent_service.settings") as mock_settings:
            mock_settings.L2_AGENT_ENABLED = False
            mock_settings.L2_AGENT_URL = "http://127.0.0.1:8123"
            mock_settings.L2_AGENT_TOKEN = None
            with self.assertRaises(L2AgentError) as ctx:
                await svc.capture_snapshot_png("002146")
            self.assertEqual(ctx.exception.status_code, 503)

    async def test_build_analysis_packet_fuses_structured_sources_gracefully(self):
        svc = L2AgentService()
        with patch("app.services.l2_agent_service.settings") as mock_settings, \
             patch.object(svc, "get_status", new=AsyncMock(return_value={
                 "configured": True,
                 "online": True,
                 "client_window": "通达信金融终端V7.73 - [分析图表-荣盛发展]",
             })), \
             patch.object(svc, "_load_latest_limit_up", new=AsyncMock(return_value={
                 "trade_date": "2026-12-29",
                 "stock_name": "荣盛发展",
                 "continuous_days": 2,
                 "is_final_sealed": True,
                 "seal_amount_wan": 5200.0,
                 "first_limit_up_time": "09:31:00",
                 "open_count": 0,
                 "reason_category": "房地产",
             })), \
             patch("app.services.l2_agent_service.hithink_finance_service") as mock_hf:
            mock_settings.L2_AGENT_ENABLED = True
            mock_settings.L2_AGENT_URL = "http://127.0.0.1:8123"
            mock_settings.L2_AGENT_TOKEN = "test-token"
            mock_hf.is_configured.return_value = True
            mock_hf.get_stock_profile_bundle = AsyncMock(return_value={
                "price": {"last_price": 1.65, "price_change_ratio_pct": 10.0, "turnover": 320000000},
                "auction": {"name": "荣盛发展", "auction_price": 1.65, "auction_pct": 10.0, "auction_amount": 48000000, "auction_unmatched": 21000},
                "valuation": {"pe_ttm": -2.1},
                "abnormal_current": [],
            })
            mock_hf.get_stock_capital_flow = AsyncMock(return_value={
                "items": [{"trade_date": "2026-12-29", "main_net": 56000000, "super_large_net": 62000000, "large_net": -6000000, "small_net": -32000000}]
            })
            mock_hf.get_stock_intel_bundle = AsyncMock(return_value={
                "institution": {
                    "trade_date": "2026-12-29",
                    "entries": [{
                        "net_total": 45000000,
                        "buy_departments": [{"name": "拉萨团结路", "seat_tag": "散户大本营", "buy_value": 25000000}],
                        "sell_departments": [{"name": "机构专用", "seat_tag": "机构", "sell_value": 18000000}],
                    }],
                },
                "anomalies": [],
            })

            packet = await svc.build_analysis_packet("002146", db=None, include_image=False)
            self.assertEqual(packet["stock_code"], "002146")
            self.assertEqual(packet["stock_name"], "荣盛发展")
            self.assertTrue(packet["l2_agent"]["online"])
            self.assertEqual(packet["snap_url"], "/api/v1/l2-agent/snap/002146?region=full")
            self.assertIn("荣盛发展 (002146)", packet["ai_prompt_markdown"])
            self.assertIn("2板", packet["ai_prompt_markdown"])
            self.assertIn("拉萨团结路", packet["ai_prompt_markdown"])


if __name__ == "__main__":
    unittest.main()
