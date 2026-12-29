import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from app.services.l2_agent_service import L2AgentError, L2AgentService
from app.services.l2_archive_service import L2ArchiveService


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

    async def test_fetch_full_day_big_orders_parses_sessions_and_clusters(self):
        svc = L2AgentService()
        page0_body = (
            'v_detail_data_sz000795=[0,"'
            "0/09:25:00/10.80/0.38/33200/35856000/B|"
            "1/09:30:00/10.75/-0.05/15382/16545679/S|"
            "2/09:30:03/10.70/-0.05/30282/32671343/S|"
            "3/13:14:36/10.85/0.20/5456/5890000/B|"
            "4/14:51:18/11.48/0.15/5978/6850000/B|"
            '5/14:51:21/11.69/0.21/70703/82440000/B"]'
        )
        fake_resp_ok = MagicMock(status_code=200, text=page0_body)
        fake_resp_empty = MagicMock(status_code=200, text="")

        async def _fake_get(url, *args, **kwargs):
            return fake_resp_ok if url.endswith("&p=0") else fake_resp_empty

        fake_client = AsyncMock()
        fake_client.__aenter__.return_value = fake_client
        fake_client.get.side_effect = _fake_get

        with patch("app.services.l2_agent_service.httpx.AsyncClient", return_value=fake_client):
            res = await svc.fetch_full_day_big_orders("000795", min_amount_wan=100.0, force=True)

        self.assertEqual(res["total_ticks"], 6)
        self.assertEqual(res["big_count"], 6)
        self.assertEqual(len(res["sessions"]), 4)
        self.assertGreaterEqual(len(res["burst_clusters"]), 2)
        # Largest burst cluster should be the 14:51:18~14:51:21 8929万 sweep!
        top_cluster = res["burst_clusters"][0]
        self.assertEqual(top_cluster["side"], "B")
        self.assertAlmostEqual(top_cluster["total_wan"], 8929.0, places=1)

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
             patch.object(svc, "fetch_full_day_big_orders", new=AsyncMock(return_value={
                 "total_ticks": 1200,
                 "big_count": 15,
                 "min_amount_wan": 100.0,
                 "total_buy_wan": 8200.0,
                 "total_sell_wan": 3100.0,
                 "total_net_wan": 5100.0,
                 "sessions": [],
                 "burst_clusters": [],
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
                "items": [{"date": "2026-12-29", "main_net": 56000000, "super_large_net": 62000000, "large_net": -6000000, "small_net": -32000000}]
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
            self.assertIn("荣盛发展 (002146)", packet["ai_prompt_markdown"])
            self.assertIn("2026-12-29", packet["ai_prompt_markdown"])
            self.assertNotIn("最近资金流(None)", packet["ai_prompt_markdown"])
            self.assertIn("全天分笔大单", packet["ai_prompt_markdown"])


class L2ArchiveServiceTests(unittest.TestCase):
    def test_save_list_get_and_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            arch = L2ArchiveService(root_dir=Path(tmp))
            entry = arch.save_png_bytes(
                "000795",
                b"\x89PNG\r\n\x1a\nFAKE",
                trigger_type="auction_0924",
                trigger_label="09:24竞价定格",
                trade_date="2026-12-29",
                window_title="通达信金融终端V7.73 - [分析图表-英洛华]",
            )
            self.assertEqual(entry["stock_code"], "000795")
            tl = arch.list_timeline("000795", trade_date="2026-12-29")
            self.assertEqual(tl["count"], 1)
            self.assertEqual(tl["available_dates"], ["2026-12-29"])

            p = arch.get_archive_image_path("000795", entry["filename"], trade_date="2026-12-29")
            self.assertTrue(p.exists())

            with self.assertRaises(L2AgentError):
                arch.get_archive_image_path("000795", "../evil.png", trade_date="2026-12-29")

            # Add older dates and verify cleanup keeps only keep_days
            for d in ("2026-12-20", "2026-12-21", "2026-12-22"):
                arch.save_png_bytes("000795", b"PNG", trade_date=d)
            removed = arch.cleanup_old_archives(keep_days=2)
            self.assertEqual(removed, 2)
            self.assertEqual(arch.list_available_dates("000795"), ["2026-12-29", "2026-12-22"])


if __name__ == "__main__":
    unittest.main()
