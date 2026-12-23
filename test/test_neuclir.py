import unittest
from types import SimpleNamespace
from unittest.mock import patch

import ir_datasets
from ir_datasets.datasets import neuclir


class TestNeuCLIR(unittest.TestCase):
    def test_queries_use_qrels_from_the_same_year(self):
        # Build fresh lazy query filters without changing the global registry.
        with patch.object(ir_datasets.registry, 'register'):
            _, subsets = neuclir._init()
        old = SimpleNamespace(query_id='5')
        new = SimpleNamespace(query_id='200')
        for lang in ['zh', 'fa', 'ru']:
            ds22 = subsets[f'1/{lang}/trec-2022']
            ds23 = subsets[f'1/{lang}/trec-2023']
            with self.subTest(lang=lang), \
                    patch.object(neuclir.ExctractedCCQueries, 'queries_iter', return_value=[old, new]), \
                    patch.object(ds22.qrels_handler(), 'qrels_iter', return_value=[old]), \
                    patch.object(ds23.qrels_handler(), 'qrels_iter', return_value=[new]):
                self.assertEqual(list(ds22.queries_iter()), [old])
                self.assertEqual(list(ds23.queries_iter()), [new])
