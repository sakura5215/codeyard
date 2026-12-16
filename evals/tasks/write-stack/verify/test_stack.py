import unittest
from stack import Stack


class TestStack(unittest.TestCase):
    def test_push_pop_order(self):
        s = Stack()
        s.push(1); s.push(2); s.push(3)
        self.assertEqual(s.pop(), 3)
        self.assertEqual(s.pop(), 2)
        self.assertEqual(s.pop(), 1)

    def test_peek_does_not_remove(self):
        s = Stack()
        s.push("a")
        self.assertEqual(s.peek(), "a")
        self.assertEqual(s.size(), 1)
        self.assertTrue(s.pop() == "a")

    def test_size_and_empty(self):
        s = Stack()
        self.assertTrue(s.is_empty())
        self.assertEqual(s.size(), 0)
        s.push(9)
        self.assertFalse(s.is_empty())
        self.assertEqual(s.size(), 1)

    def test_empty_pop_raises(self):
        s = Stack()
        with self.assertRaises(IndexError):
            s.pop()

    def test_empty_peek_raises(self):
        s = Stack()
        with self.assertRaises(IndexError):
            s.peek()


if __name__ == "__main__":
    unittest.main()
