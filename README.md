# Beam Transactions Pipeline

Apache Beam batch pipeline that reads transaction data from GCS, filters and aggregates it, and writes compressed JSON output.

## Requirements

- Python 3.11+
- pip
- [Google Cloud SDK](https://cloud.google.com/sdk/docs/install)

## Setup

```bash
python3.11 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## Authenticate with Google Cloud

```bash
gcloud auth application-default login
```

## Run the pipeline

```bash
python3.11 pipeline/transactions.py
```

Output is written to `output/results.jsonl.gz`.

## Run tests

```bash
python3.11 -m pytest tests/ -v
```

## What it does

1. Reads transactions from `gs://cloud-samples-data/bigquery/sample-transactions/transactions.csv`
2. Filters to transactions with `transaction_amount > 20` and date on or after 2010
3. Sums total amount by date
4. Writes results as compressed JSONL to `output/results.jsonl.gz`

All pipeline steps are grouped into a single Composite Transform (`TransactionSummary`).