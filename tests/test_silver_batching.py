import unittest

from silver_scripts.batching import BATCH_SIZE, executemany_batched


class FakeCursor:
    def __init__(self):
        self.batch_lengths = []

    def executemany(self, _statement, rows):
        self.batch_lengths.append(len(rows))


class SilverBatchingTests(unittest.TestCase):
    def test_database_writes_are_sent_in_chunks_of_500(self):
        cursor = FakeCursor()
        rows = [{"id": number} for number in range(1201)]

        executemany_batched(cursor, "MERGE ...", rows)

        self.assertEqual(BATCH_SIZE, 500)
        self.assertEqual([500, 500, 201], cursor.batch_lengths)

    def test_empty_input_does_not_execute(self):
        cursor = FakeCursor()
        executemany_batched(cursor, "MERGE ...", [])
        self.assertEqual([], cursor.batch_lengths)

    def test_nonpositive_batch_size_is_rejected(self):
        with self.assertRaises(ValueError):
            executemany_batched(FakeCursor(), "MERGE ...", [1], batch_size=0)


if __name__ == "__main__":
    unittest.main()
