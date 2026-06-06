import apache_beam as beam
from apache_beam.io import ReadFromText, WriteToText
from apache_beam.options.pipeline_options import PipelineOptions
import json

INPUT_FILE = 'gs://cloud-samples-data/bigquery/sample-transactions/transactions.csv'
OUTPUT_FILE = 'output/results.jsonl.gz'


def parse_row(line):
    parts = line.split(',') #splitting on commas
    full_date = parts[0].strip()
    date_only = full_date.split(' ')[0]  #added split to extract just date from date + timestamps
    return {
        'date': date_only,
        'transaction_amount': float(parts[3].strip())
    }


def is_valid(row):
    year = int(row['date'][:4])
    return row['transaction_amount'] > 20 and year >= 2010 #checking if the conditions are met


def to_key_value(row):
    return (row['date'], row['transaction_amount']) #preparing to group by date, and value gets summed


def format_output(kv):
    date, total = kv
    return json.dumps({'date': date, 'total_amount': round(total, 2)})


class TransactionSummary(beam.PTransform):
    def expand(self, pcoll): #chaining the four helper functions
        return (
            pcoll
            | 'ParseRows'    >> beam.Map(parse_row)
            | 'FilterRows'   >> beam.Filter(is_valid)
            | 'ToKeyValue'   >> beam.Map(to_key_value)
            | 'SumByDate'    >> beam.CombinePerKey(sum)
            | 'FormatOutput' >> beam.Map(format_output)
        )


def run(): #pipeline is constructed and executed
    options = PipelineOptions()
    with beam.Pipeline(options=options) as p:
        (
            p
            | 'ReadCSV'  >> ReadFromText(INPUT_FILE, skip_header_lines=1)
            | 'Process'  >> TransactionSummary()
            | 'Write'    >> WriteToText(OUTPUT_FILE, file_name_suffix='')
        )


if __name__ == '__main__':
    run()