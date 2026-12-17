"""Check generated inputs in memory and print counts without persisting rows."""

import argparse
import json
from pathlib import Path
from uuid import UUID

import pandas as pd

from src.schemas import KEYS
from src.validation import validate


# Run python -m scripts.validate_batches RUN_ID from the root. Use your own
# generated folder name so Python can find the manifests and both batches.
def process(run_id):
    data = Path(__file__).resolve().parents[1] / "data"
    for batch in ("batch1", "batch2"):
        folder = data / "generated" / run_id / batch
        manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        # Customers arrive in Batch 1 only. Verify filenames before opening them.
        tables = set(KEYS) if batch == "batch1" else set(KEYS) - {"customers"}
        if (manifest["schema_version"] != 1 or manifest["logical_batch_id"] != batch
                or manifest["run_id"] != run_id
                or set(manifest["files"]) != {f"{name}.csv" for name in tables}):
            raise ValueError(f"{batch}: unexpected manifest")

        for filename, expected in manifest["files"].items():
            raw = pd.read_csv(folder / filename, dtype="string", keep_default_na=False)
            if len(raw) != expected:
                raise ValueError(f"{filename}: expected {expected} rows, got {len(raw)}")
            # Keep rows in memory. Printing counts avoids sharing raw customer data.
            good, bad = validate(raw, Path(filename).stem, batch)
            print(batch, filename, "accepted", len(good), "quarantined", len(bad),
                  bad["error_reason"].value_counts().to_dict())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id", type=UUID)
    process(parser.parse_args().run_id.hex)
