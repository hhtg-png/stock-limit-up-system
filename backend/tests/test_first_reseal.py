import unittest
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from app.services.first_reseal import observe_reseals, read_reseals


class FirstResealTest(unittest.TestCase):
    def test_first_reseal_survives_second_open_and_restart(self):
        day = date(2026, 12, 17)
        first = datetime(2026, 12, 17, 9, 25, 1)
        row = dict(stock_code="600376", first_limit_up_time=first, open_count=1,
                   final_seal_time=first, is_final_sealed=True)
        read_reseals.cache_clear()
        self.addCleanup(read_reseals.cache_clear)
        with TemporaryDirectory() as tmp, patch("app.services.first_reseal.Path", return_value=Path(tmp)):
            observe_reseals(day, [row])
            self.assertEqual(read_reseals(day), {})
            row["final_seal_time"] = first.replace(minute=31)
            observe_reseals(day, [dict(row, is_final_sealed=False), dict(row, open_count=2)])
            self.assertEqual(read_reseals(day), {})
            observe_reseals(day, [row])
            read_reseals.cache_clear()
            later = dict(row, open_count=2, final_seal_time=first.replace(hour=10))
            later.pop("first_reseal_time", None)
            observe_reseals(day, [later])
            self.assertEqual(later["first_reseal_time"], "09:31:01")
