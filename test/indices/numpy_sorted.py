import tempfile
import unittest
import numpy as np
from ir_datasets.indices import FileAccess, NumpySortedIndex


class TestNumpySortedIndex(unittest.TestCase):
    def test_longer_keys_do_not_match_stored_prefixes(self):
        with tempfile.TemporaryDirectory() as d:
            path = f'{d}/idx'
            idx = NumpySortedIndex(path)
            idx.add('abc', 0)
            idx.add('文', 8)
            idx.commit()
            idx.close()

            for access in (FileAccess.MMAP, FileAccess.MEMORY):
                with self.subTest(access=access):
                    idx = NumpySortedIndex(path, file_access=access)
                    try:
                        self.assertEqual(idx['abcd'], [-1])
                        self.assertEqual(idx['文a', '文', 'ab', 'abc', 'abcd'], [-1, 8, -1, 0, -1])
                        self.assertEqual(idx[[]], [])
                    finally:
                        idx.close()

    def test_numpy_sorted_index(self):
        with tempfile.NamedTemporaryFile() as f:
            idx = NumpySortedIndex(f.name)
            values = idx['key', 'key1231', 'key', 'missing']
            self.assertEqual(len(idx), 0)
            self.assertEqual(tuple(iter(idx)), tuple())
            values = idx['key', 'key1231', 'key', 'missing']
            self.assertEqual(values[0], -1)
            self.assertEqual(values[1], -1)
            self.assertEqual(values[2], -1)
            self.assertEqual(values[3], -1)

            idx.add('k', 1)
            idx.add('key', 3)
            idx.add('key4', 2)
            idx.add('key1231', 4)
            idx.add('k', 3)
            idx.commit()
            self.assertEqual(len(idx), 4)
            values = idx['key', 'key1231', 'key', 'missing']
            self.assertEqual(values[0], 3)
            self.assertEqual(values[1], 4)
            self.assertEqual(values[2], 3)
            self.assertEqual(values[3], -1)
            idx.add('key', 5)
            idx.add('key4', 1)
            idx.add('key5', 8)
            idx.commit()
            self.assertEqual(len(idx), 5)
            values = idx['key', 'key1231', 'key']
            self.assertEqual(values[0], 5)
            self.assertEqual(values[1], 4)
            self.assertEqual(values[2], 5)
            values = idx['key4']
            self.assertEqual(values[0], 1)
            idx.close()
            self.assertEqual(len(idx), 5)
            values = idx['key4']
            self.assertEqual(values[0], 1)
            self.assertEqual(tuple(iter(idx)), ('k', 'key', 'key1231', 'key4', 'key5'))

            idx.close()


if __name__ == '__main__':
    unittest.main()
