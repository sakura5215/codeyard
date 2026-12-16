import unittest
from stats import process


class TestStats(unittest.TestCase):
    def test_process(self):
        self.assertEqual(process("1,2,3"), "count=3 total=6 mean=2.0 max=3")

    def test_single(self):
        self.assertEqual(process("5"), "count=1 total=5 mean=5.0 max=5")


if __name__ == "__main__":
    unittest.main()
