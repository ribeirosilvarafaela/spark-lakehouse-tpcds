import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).parents[1]


class GeneratorCliTest(unittest.TestCase):
    def test_batch_id_cannot_escape_raw_directory(self):
        result = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts" / "generate_tpcds.py"),
                "--batch-id", "../escape",
                "--output", str(ROOT / "tests" / "_not_used"),
            ],
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(0, result.returncode)
        self.assertIn("batch-id must contain only letters, digits, _ or -", result.stderr)


if __name__ == "__main__":
    unittest.main()

