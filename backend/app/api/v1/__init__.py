# API v1 package
from fastapi import APIRouter

from app.api.v1 import auction_monitor, config, daily_analysis, dragon_tiger, dynamic_groups, hot_rank, intelligence, l2_agent, limit_up, live_reviews, market, review, statistics, tdx_plugins, trading_playbook, tts, watchlist, websocket

api_router = APIRouter()
api_router.include_router(dynamic_groups.router, prefix="/dynamic-groups", tags=["动态板块"])

api_router.include_router(limit_up.router, prefix="/limit-up", tags=["涨停"])
api_router.include_router(statistics.router, prefix="/statistics", tags=["统计"])
api_router.include_router(review.router, prefix="/statistics/review", tags=["复盘"])
api_router.include_router(daily_analysis.router, prefix="/statistics/daily-analysis", tags=["每日分析"])
api_router.include_router(intelligence.router, prefix="/intelligence", tags=["知识智能"])
api_router.include_router(live_reviews.router, prefix="/live-reviews", tags=["直播复盘"])
api_router.include_router(hot_rank.router, prefix="/hot-rank", tags=["人气热榜"])
api_router.include_router(watchlist.router, prefix="/watchlist", tags=["自选观察池"])
api_router.include_router(dragon_tiger.router, prefix="/dragon-tiger", tags=["龙虎榜"])
api_router.include_router(auction_monitor.router, prefix="/auction-monitor", tags=["竞价异动"])
api_router.include_router(l2_agent.router, prefix="/l2-agent", tags=["L2视觉取数"])
api_router.include_router(market.router, prefix="/market", tags=["行情"])
api_router.include_router(config.router, prefix="/config", tags=["配置"])
api_router.include_router(tdx_plugins.router, prefix="/tdx-plugins", tags=["通达信插件"])
api_router.include_router(tts.router, prefix="/tts", tags=["语音播报"])
api_router.include_router(
    trading_playbook.router,
    prefix="/trading-playbook",
    tags=["交易预案"],
)
