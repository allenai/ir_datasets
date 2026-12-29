import tempfile
import unittest
from unittest.mock import Mock
import numpy as np
from ir_datasets.indices import CacheDocstore, Lz4PickleLookup, FileAccess
from ir_datasets.formats import GenericDoc


class TestCacheDocstore(unittest.TestCase):
    def test_iterator_reuses_cached_documents(self):
        full_store = Mock(_doc_cls=GenericDoc, _id_field='doc_id')
        with tempfile.TemporaryDirectory() as path:
            store = CacheDocstore(full_store, path)
            try:
                with store.cache.transaction() as trans:
                    trans.add(GenericDoc('a', 'a'))
                    trans.add(GenericDoc('b', 'b'))
                full_store.get_many_iter.side_effect = AssertionError("Unexpected fallback for cached IDs")
                docs = store.get_many(iter(['a', 'b']), field='text')
                self.assertEqual(docs, {'a': 'a', 'b': 'b'})

                docs = list(store.get_many_iter(i for i in ['a', 'b']))
                self.assertCountEqual(docs, [GenericDoc('a', 'a'), GenericDoc('b', 'b')])
                full_store.get_many_iter.assert_not_called()
            finally:
                store.cache.close()


class TestLz4PickleLookup(unittest.TestCase):
    def test_lz4_pickle_lookup(self):
        for file_access in FileAccess.__members__.values():
            with tempfile.TemporaryDirectory() as d:
                idx = Lz4PickleLookup(d, GenericDoc, "doc_id", ['doc_id'], file_access=file_access)
                self.assertEqual(tuple(idx['id3', 'id2', 'id1', 'id4']), tuple())
                self.assertEqual(tuple(iter(idx)), tuple())
                with idx.transaction() as trans:
                    trans.add(GenericDoc('id1', 'some text'))
                    trans.add(GenericDoc('id2', 'some other text'))
                    trans.add(GenericDoc('id3', 'short'))
                    trans.add(GenericDoc('id2', 'duplicate - should overwrite'))
                self.assertEqual(list(idx['id1'])[0], GenericDoc('id1', 'some text'))
                self.assertEqual(list(idx['id2'])[0], GenericDoc('id2', 'duplicate - should overwrite'))
                self.assertEqual(list(idx['id3'])[0], GenericDoc('id3', 'short'))
                results = tuple(idx['id3', 'id2', 'id1', 'id4'])
                self.assertEqual(results, (GenericDoc('id1', 'some text'), GenericDoc('id3', 'short'), GenericDoc('id2', 'duplicate - should overwrite')))

                with idx.transaction() as trans:
                    trans.add(GenericDoc('id1', 'new text'))
                    trans.add(GenericDoc('id4', 'new doc'))
                self.assertEqual(list(idx['id1'])[0], GenericDoc('id1', 'new text'))
                self.assertEqual(list(idx['id2'])[0], GenericDoc('id2', 'duplicate - should overwrite'))
                self.assertEqual(list(idx['id3'])[0], GenericDoc('id3', 'short'))
                self.assertEqual(list(idx['id4'])[0], GenericDoc('id4', 'new doc'))
                results = tuple(idx['id3', 'id2', 'id1', 'id4'])
                self.assertEqual(results, (GenericDoc('id3', 'short'), GenericDoc('id2', 'duplicate - should overwrite'), GenericDoc('id1', 'new text'), GenericDoc('id4', 'new doc')))

                with idx.transaction() as trans:
                    trans.add(GenericDoc('id1', 'newer text'))
                    trans.add(GenericDoc('id4', 'newer doc'))
                    trans.rollback()
                self.assertEqual(list(idx['id1'])[0], GenericDoc('id1', 'new text'))
                self.assertEqual(list(idx['id2'])[0], GenericDoc('id2', 'duplicate - should overwrite'))
                self.assertEqual(list(idx['id3'])[0], GenericDoc('id3', 'short'))
                self.assertEqual(list(idx['id4'])[0], GenericDoc('id4', 'new doc'))
                results = tuple(idx['id3', 'id2', 'id1', 'id4'])
                self.assertEqual(results, (GenericDoc('id3', 'short'), GenericDoc('id2', 'duplicate - should overwrite'), GenericDoc('id1', 'new text'), GenericDoc('id4', 'new doc')))

                idx.close()



if __name__ == '__main__':
    unittest.main()
