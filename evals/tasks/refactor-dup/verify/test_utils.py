import unittest
from utils import add_hello, add_hi, add_hey, add_prefix


class TestUtils(unittest.TestCase):
    def test_behaviour_unchanged(self):
        self.assertEqual(add_hello("team"), "hello team")
        self.assertEqual(add_hi("team"), "hi team")
        self.assertEqual(add_hey("team"), "hey team")

    def test_empty(self):
        self.assertEqual(add_hello(""), "hello ")

    def test_generic(self):
        self.assertEqual(add_prefix("x", "yo"), "yo x")


if __name__ == "__main__":
    unittest.main()
