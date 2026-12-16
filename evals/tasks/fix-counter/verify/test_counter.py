import unittest
from counter import Counter


class TestCounter(unittest.TestCase):
    def test_increment_returns_new_value(self):
        c = Counter()
        self.assertEqual(c.increment(), 1)
        self.assertEqual(c.increment(), 2)

    def test_increment_by(self):
        c = Counter(10)
        self.assertEqual(c.increment(5), 15)
        self.assertEqual(c.value(), 15)

    def test_returns_value_not_just_prints(self):
        c = Counter(3)
        c.increment()
        self.assertEqual(c.value(), 4)

    def test_independent_instances(self):
        a, b = Counter(), Counter()
        a.increment()
        self.assertEqual(b.value(), 0)


if __name__ == "__main__":
    unittest.main()
