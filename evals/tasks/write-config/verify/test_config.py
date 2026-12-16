import os
import tempfile
import unittest
from config import read_ini, write_ini


class TestConfig(unittest.TestCase):
    def test_read(self):
        with tempfile.NamedTemporaryFile("w", suffix=".ini", delete=False) as f:
            f.write("# comment\na = 1\n\n  b  =  hello world  \n")
            path = f.name
        try:
            self.assertEqual(read_ini(path), {"a": "1", "b": "hello world"})
        finally:
            os.unlink(path)

    def test_roundtrip(self):
        data = {"x": "1", "y": "two words", "z": ""}
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "t.ini")
            write_ini(path, data)
            self.assertEqual(read_ini(path), data)

    def test_write_order(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "o.ini")
            write_ini(path, {"k2": "b", "k1": "a"})
            with open(path) as f:
                lines = [line.rstrip("\n") for line in f]
        self.assertEqual(lines, ["k2 = b", "k1 = a"])


if __name__ == "__main__":
    unittest.main()
