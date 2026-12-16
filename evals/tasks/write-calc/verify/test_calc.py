import unittest
from calc import evaluate


class TestCalc(unittest.TestCase):
    def test_add(self):
        self.assertEqual(evaluate("1 + 2"), 3)

    def test_precedence(self):
        self.assertEqual(evaluate("1 + 2 * 3"), 7)
        self.assertEqual(evaluate("10 - 4 / 2"), 8)

    def test_division(self):
        self.assertEqual(evaluate("7 / 2"), 3)
        self.assertEqual(evaluate("0 / 5"), 0)

    def test_single_number(self):
        self.assertEqual(evaluate("42"), 42)

    def test_long_chain(self):
        self.assertEqual(evaluate("2 * 3 + 4 * 5"), 26)

    def test_invalid(self):
        for bad in ["1 +", "+ 1", "a + 1", "1 ^ 2", ""]:
            with self.assertRaises(ValueError):
                evaluate(bad)


if __name__ == "__main__":
    unittest.main()
