"""Offline verifier for recovering the private HistData XAU/USD ZIP outside the repo."""

import argparse
import hashlib
import json
from pathlib import Path
import zipfile

from azworxquant.v6.tick_import import REPO

EXPECTED_ZIP_SHA256 = "34cfc9f2412e88ba345692077e952b4c34f17a011af0eb7b2fbac34165ec075f"
EXPECTED_CSV_SHA256 = "cfe21e5e20070d99d611d55db87a581a0747ee1b1273601676484f86c1d7f758"


def verify_histdata_zip(zip_path: Path, out_dir: Path) -> dict:
    if out_dir.resolve().is_relative_to(REPO):
        raise ValueError("private historical output directory must be outside the repository")
    raw_zip = zip_path.read_bytes()
    zip_sha = hashlib.sha256(raw_zip).hexdigest()
    if zip_sha != EXPECTED_ZIP_SHA256:
        raise ValueError(f"ZIP SHA-256 mismatch: {zip_sha} != {EXPECTED_ZIP_SHA256}")

    with zipfile.ZipFile(zip_path) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if len(csv_names) != 1:
            raise ValueError(f"expected 1 CSV in archive, found {len(csv_names)}")
        csv_bytes = zf.read(csv_names[0])
        csv_sha = hashlib.sha256(csv_bytes).hexdigest()
        if csv_sha != EXPECTED_CSV_SHA256:
            raise ValueError(f"CSV SHA-256 mismatch: {csv_sha} != {EXPECTED_CSV_SHA256}")

    out_dir.mkdir(parents=True, exist_ok=True)
    csv_out = out_dir / Path(csv_names[0]).name
    csv_out.write_bytes(csv_bytes)
    return {
        "zip_sha256": zip_sha,
        "csv_sha256": csv_sha,
        "csv_extracted": str(csv_out),
        "human_review_required": True,
        "native_rc10_gate": "CLOSED_UNTIL_2026_12_10_10_08_15_WIB",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zip", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(verify_histdata_zip(args.zip, args.out_dir), indent=2))


if __name__ == "__main__":
    main()
