import unittest
from words import reverse_words


class TestReverseWords(unittest.TestCase):
    def test_two_words(self):
        self.assertEqual(reverse_words("hello world"), "world hello")

    def test_three_words(self):
        self.assertEqual(reverse_words("a b c"), "c b a")

    def test_single_word(self):
        self.assertEqual(reverse_words("hello"), "hello")

    def test_letters_unchanged(self):
        self.assertEqual(reverse_words("Ab Cd"), "Cd Ab")

    def test_multiple_spaces(self):
        self.assertEqual(reverse_words("a  b"), "b a")


if __name__ == "__main__":
    unittest.main()
