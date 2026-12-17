# ChronosLedger

## Cloud storage

Start with the [guided AWS console lab](docs/AWS_SETUP.md) and [CloudFormation template](infra/storage.json). Persistent lakehouse data belongs in S3. Code, tests, architecture notes and run instructions live in this repository. Raw inputs and generated upload batches stay out of Git.

Learn to reconcile orders and payments and measure delivery performance on Olist data. The first example runs locally with synthetic payments.

## PowerShell setup

From the project root with Python 3.13, create the environment once and install dependencies.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --disable-pip-version-check --retries 1 -r requirements.txt
```

Verify the environment with a synthetic two-payment example.

```powershell
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -c "import sys, pandas as pd; print(sys.executable, pd.__version__); print(pd.Series([600, 1000]).sum())"
```

Expect no broken requirements, the project interpreter, Pandas 3.0.6 and 1600. No AWS credentials or data required.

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

Place the four Olist files for orders, order_items, order_payments and customers in `kaggle_data/` using their original `olist_<name>_dataset.csv` filenames. Run from the project root.

```powershell
.\.venv\Scripts\python.exe scripts/profile_data.py
```

The script reads the CSVs without editing them and prints summaries. Compare with the [source profile](docs/SOURCE_PROFILE.md). Keep the problem statement in docs/specification.pdf locally. See [architecture decisions](docs/DECISIONS.md).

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

From the repository root run `.\.venv\Scripts\python.exe -m scripts.validate_batches RUN_ID` with the generated directory name in place of RUN_ID. This optional in-memory check prints counts only. It checks v1 manifests, required columns and row counts. Accepted counts include replays. The AWS processor and S3 publication are pending.
