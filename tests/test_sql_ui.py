import importlib.util
import unittest
from pathlib import Path

APP = Path(__file__).parents[1] / "sql_ui" / "app.py"
SPEC = importlib.util.spec_from_file_location("sql_ui", APP)
sql_ui = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sql_ui)


class QueryValidationTest(unittest.TestCase):
    def test_accepts_read_only_queries(self):
        for statement in ("SELECT 1;", "SHOW TABLES", "DESCRIBE lakehouse.gold.sales", "EXPLAIN SELECT 1"):
            self.assertTrue(sql_ui.validate_query(statement))

    def test_rejects_empty_and_mutating_queries(self):
        for statement in ("", "DELETE FROM sales", "CALL lakehouse.system.expire_snapshots()"):
            with self.assertRaises(ValueError):
                sql_ui.validate_query(statement)


if __name__ == "__main__":
    unittest.main()
