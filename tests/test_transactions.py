import unittest
import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to
from pipeline.transactions import parse_row, is_valid, TransactionSummary


class TestParseRow(unittest.TestCase):
    def test_parses_date_correctly(self):
        line = "2011-01-01 00:00:00 UTC,store,100,25.00"
        result = parse_row(line)
        self.assertEqual(result['date'], '2011-01-01')

    def test_parses_amount_correctly(self):
        line = "2011-01-01 00:00:00 UTC,store,100,25.00"
        result = parse_row(line)
        self.assertEqual(result['transaction_amount'], 25.0)


class TestIsValid(unittest.TestCase):
    def test_passes_valid_row(self):
        self.assertTrue(is_valid({'date': '2011-01-01', 'transaction_amount': 25.0}))

    def test_excludes_low_amount(self):
        self.assertFalse(is_valid({'date': '2011-01-01', 'transaction_amount': 10.0}))

    def test_excludes_before_2010(self):
        self.assertFalse(is_valid({'date': '2009-06-01', 'transaction_amount': 50.0}))

    def test_excludes_amount_exactly_20(self):
        self.assertFalse(is_valid({'date': '2011-01-01', 'transaction_amount': 20.0}))


class TestTransactionSummaryComposite(unittest.TestCase):
    def test_sums_correctly(self):
        input_rows = [
            "2011-01-01 00:00:00 UTC,store,100,25.00",  # included
            "2011-01-01 00:00:00 UTC,store,200,15.00",  # excluded (amount <= 20)
            "2009-06-01 00:00:00 UTC,store,300,50.00",  # excluded (before 2010)
            "2011-03-05 00:00:00 UTC,store,400,30.00",  # included, different date
        ]
        expected = [
            '{"date": "2011-01-01", "total_amount": 25.0}',
            '{"date": "2011-03-05", "total_amount": 30.0}',
        ]

        with TestPipeline() as p:
            result = (
                p
                | beam.Create(input_rows)
                | TransactionSummary()
            )
            assert_that(result, equal_to(expected))


if __name__ == '__main__':
    unittest.main()