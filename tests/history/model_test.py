import unittest
from dataclasses import replace

from model import Attempt, check

put = Attempt(1, 2, "put", "k", "a", 1, "A", status="OK", revision=5)
read = Attempt(7, 8, "get", "k", status="OK", revision=5, result="A")
cas = Attempt(3, 6, "cas", "k", "b", 1, "B", 5, "OK", 8)


class HistoryTest(unittest.TestCase):
    def test_lost_or_stale_read(self):
        self.assertTrue(check([put, read]))
        self.assertFalse(check([put, replace(read, status="NOT_FOUND", revision=0, result="")]))
        self.assertFalse(check([put, cas, read]))
        self.assertTrue(check([put, cas, replace(read, start=4)]))

    def test_race(self):
        other = replace(cas, start=4, end=5, client="c", value="C", revision=9)
        self.assertFalse(check([put, cas, other]))
        self.assertTrue(check([put, replace(other, status="CONFLICT", revision=8), cas]))

    def test_retry(self):
        retry = replace(put, start=9, end=10)
        lost = replace(put, status="PENDING", revision=0)
        self.assertTrue(check([lost, read, retry]))
        self.assertTrue(check([lost, replace(read, status="NOT_FOUND", revision=0, result="")]))
        self.assertFalse(check([lost, read, replace(retry, revision=9)]))
        self.assertFalse(check([put, replace(retry, revision=9)]))
        self.assertTrue(check([put, replace(retry, value="X", status="INVALID", revision=0)]))

    def test_cached_conflict(self):
        conflict = replace(cas, expected=2, status="CONFLICT", revision=5)
        update = replace(cas, start=7, end=8, client="c")
        retry = replace(conflict, start=9, end=10)
        self.assertTrue(check([put, conflict, update, retry]))
        self.assertFalse(check([put, conflict, update, replace(retry, revision=8)]))

    def test_delete_recreate(self):
        delete = replace(cas, op="delete", expected=0, value="")
        create = replace(cas, start=9, end=10, request=2, expected=0, revision=10)
        self.assertTrue(check([put, delete, create]))
        self.assertFalse(check([put, delete, replace(create, revision=5)]))


if __name__ == "__main__":
    unittest.main()
