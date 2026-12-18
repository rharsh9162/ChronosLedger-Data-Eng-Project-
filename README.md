# ChronosLedger

[File-by-file reading order and verified results](docs/READING_ORDER.md) · [Reusable AI brief for a new cloud data hackathon](CLOUD_DATA_HACKATHON.md)

ChronosLedger reconciles late payments against order totals and measures delivery performance using the Brazilian Olist dataset. Batch 2 updates only affected orders and state-month groups, then writes complete versioned Parquet snapshots for the changed tables.

```mermaid
flowchart LR
  Bronze[S3 Bronze] --> SQS --> Intake[Lambda intake]
  SQS -->|Failed deliveries| DLQ
  Intake -->|Manifest| SF[Step Functions]
  SF --> Check[Lambda readiness] --> Silver[Glue Silver] --> Gold[Glue Gold]
  Silver --> Rejects[S3 quarantine]
  Silver --> S3[S3 verified snapshots]
  Gold --> S3
  S3 -->|Demo publisher| Catalog[Glue Catalog] --> Athena
```

**Already deployed?** Run the [final demo](docs/FINAL_DEMO.md) to compare a verified automatic replay with the original Batch 2 snapshot, measure partition pruning and test the DLQ. The publisher is a separate CLI step. The workflow finishes after Gold verification.

## Start on your laptop

Install Git and Python 3.13. Clone into a new folder and run all commands from its root. The examples and tests run without Kaggle files or AWS credentials.

```sh
git clone https://github.com/rharsh9162/ChronosLedger-Data-Eng-Project-.git ChronosLedger
cd ChronosLedger
```

**Windows PowerShell**

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

**macOS or Linux**

```sh
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m unittest discover -s tests -v
```

Expect 30 tests and `OK`. For the remaining PowerShell commands on macOS or Linux, replace `.\.venv\Scripts\python.exe` with `python`. In VS Code select the interpreter inside this checkout's .venv.

## Phase 1.1 · A late payment

Run the example from the project root in PowerShell.

```powershell
.\.venv\Scripts\python.exe examples/payment_arrivals.py
```

Order O101 has an invoice for 1600. The first batch has no payment. The second brings two payments, 600 and 1000. A replay should leave the total at 1600. The example models one order in memory and assumes exact repeats. Running it again starts a fresh demonstration.

## Phase 1.2 · What one row represents

```powershell
.\.venv\Scripts\python.exe examples/order_grain.py
```

Inspect the four pairs produced by joining two items to two payments for O101. Both totals incorrectly reach 3200. Aggregating each side to one row per order before joining gives 1600 on both sides. The script checks both results with assertions using Python's built-in SQLite. Its inner join only covers IDs present on both sides. The full pipeline will also retain unpaid orders and orphan payments.

## Phase 1.3 · Profile the Olist sources

Download the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and follow its license terms. Create `kaggle_data` beside `scripts` and extract these files directly into it. Avoid opening and resaving them in Excel, which can change timestamps and IDs.

```text
kaggle_data/
    olist_orders_dataset.csv
    olist_order_items_dataset.csv
    olist_order_payments_dataset.csv
    olist_customers_dataset.csv
```

```powershell
.\.venv\Scripts\python.exe scripts/profile_data.py
```

The script reads the CSVs without editing them and prints summaries. Compare with the [source profile](docs/SOURCE_PROFILE.md) and [architecture decisions](docs/DECISIONS.md). No PDF is required.

## Phase 1.4 · Audit joins

Run `.\.venv\Scripts\python.exe scripts/audit_joins.py` to measure repeated and excluded payments. See the [relationship diagram and results](docs/ORDER_MODEL.md).

## Phase 2 · Generate incremental inputs

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe scripts/generate_batches.py --seed 42
```

Each execution writes a fresh local `data/generated/<run_id>/` with batch1 and batch2 directories. Each directory receives its manifest last. Use both batches from one run. Repeating the same seed with the same ordered inputs and environment reproduces the CSV contents. Keep runs local.

Batch 1 carries all orders, items and customers plus the early payments. Batch 2 payment rows are ordered as delayed originals, replays, synthetic orphans and invalid payments. Batch 2 orders and items contain only invalid copies. See [generation decisions](docs/DECISIONS.md) for the sampling rules. Generation preserves source violations for downstream validation.

## Phase 3.1–3.2 · Validate and quarantine

Replace `RUN_ID` below with the last folder name printed by the generator. It changes every run. Use the same ID for both batches.

```powershell
.\.venv\Scripts\python.exe -m scripts.validate_batches RUN_ID
.\.venv\Scripts\python.exe -m scripts.upload_batches preview --run RUN_ID --batch batch1
.\.venv\Scripts\python.exe -m scripts.upload_batches preview --run RUN_ID --batch batch2
```

With the profiled source and seed 42, expect 9 rejected rows in Batch 1 and 208 in Batch 2. The previews list five and four objects respectively, each ending in manifest.json. Validation runs in memory and accepts replays for later deduplication. None of these commands uploads data.

## Optional AWS lab

Deploy [the two shared Glue jobs and Step Functions workflow](docs/PIPELINE.md). See [Silver validation](docs/GLUE.md) for the transformation rules.

After Silver verification, [register all four Silver tables and query them with Athena](docs/ATHENA.md).

Then [build and query the Batch 1 Gold reconciliation fact and monthly state KPIs](docs/GOLD.md).

With both snapshots verified, [reconcile late payments and test Batch 2 replay](docs/BATCH2.md).

Install AWS CLI v2 separately for live checks and uploads. The Python uploader invokes the CLI and keeps the manifest last. Local previews need no AWS installation.

Follow the [console walkthrough](docs/AWS_SETUP.md) with your own AWS account and [CloudFormation template](infra/storage.json). Keep credentials, downloaded datasets and generated batches out of Git. S3 storage and requests can incur charges.
