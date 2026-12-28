"""Safe retention pruning for high-volume SQLite append-only revision/export tables."""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Dict

from loguru import logger
from sqlalchemy import text

from app.database import async_session_maker


async def prune_sqlite_bloat_tables(*, keep_days: int = 14) -> Dict[str, Any]:
    """Prune stale append-only revision/export logs while preserving active records & recent history."""
    cutoff = (datetime.now() - timedelta(days=max(keep_days, 3))).strftime("%Y-%m-%d %H:%M:%S")
    cutoff_date = (datetime.now() - timedelta(days=max(keep_days, 3))).strftime("%Y-%m-%d")
    deleted: Dict[str, int] = {}

    async with async_session_maker() as session:
        existing_tables = {
            r[0]
            for r in (
                await session.execute(
                    text("SELECT name FROM sqlite_master WHERE type='table'")
                )
            ).all()
        }

        async def _run_delete(table: str, sql: str, params: Dict[str, Any]) -> None:
            if table not in existing_tables:
                return
            try:
                res = await session.execute(text(sql), params)
                deleted[table] = int(res.rowcount or 0)
            except Exception as exc:
                logger.warning("Prune skipped for {}: {}", table, exc)

        # 1. Obsidian export history: keep latest 2,000 rows
        await _run_delete(
            "trading_playbook_obsidian_exports",
            """
            DELETE FROM trading_playbook_obsidian_exports
            WHERE id NOT IN (
                SELECT id FROM trading_playbook_obsidian_exports
                ORDER BY id DESC LIMIT 2000
            )
            """,
            {},
        )

        # 2. Superseded trading plan versions older than keep_days (always keep status='active' + recent)
        await _run_delete(
            "trading_plan_versions",
            """
            DELETE FROM trading_plan_versions
            WHERE status != 'active'
              AND target_trade_date < :cutoff_date
              AND id NOT IN (
                  SELECT MAX(id) FROM trading_plan_versions GROUP BY target_trade_date
              )
            """,
            {"cutoff_date": cutoff_date},
        )

        # 3. Dynamic group history revisions: keep latest 3 per group + recent
        await _run_delete(
            "dynamic_group_history_revisions",
            """
            DELETE FROM dynamic_group_history_revisions
            WHERE id NOT IN (
                SELECT id FROM (
                    SELECT id, ROW_NUMBER() OVER (PARTITION BY group_id ORDER BY id DESC) AS rn
                    FROM dynamic_group_history_revisions
                ) WHERE rn <= 3
            )
            """,
            {},
        )

        # 4. Dynamic group stock history revisions: keep latest 2 per (group_id, stock_code)
        await _run_delete(
            "dynamic_group_stock_history_revisions",
            """
            DELETE FROM dynamic_group_stock_history_revisions
            WHERE id NOT IN (
                SELECT id FROM (
                    SELECT id, ROW_NUMBER() OVER (PARTITION BY group_id, stock_code ORDER BY id DESC) AS rn
                    FROM dynamic_group_stock_history_revisions
                ) WHERE rn <= 2
            )
            """,
            {},
        )

        # 5. Stale TDX stock move cache older than 7 days
        move_cutoff = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
        await _run_delete(
            "tdx_stock_move_cache",
            "DELETE FROM tdx_stock_move_cache WHERE updated_at < :cutoff",
            {"cutoff": move_cutoff},
        )

        await session.commit()
        try:
            await session.execute(text("PRAGMA wal_checkpoint(TRUNCATE)"))
        except Exception:
            pass

    logger.info("SQLite bloat pruning completed: {}", deleted)
    return {"cutoff": cutoff, "deleted": deleted}
