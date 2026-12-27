import csv
import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
import requests

CATALOG_URL = (
    "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items"
)
BASE_DIR = Path(__file__).resolve().parent
MAX_WORKERS = 6


def snake_case(column):
    column = column.strip().replace("'", "").replace("’", "")
    column = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", column)
    column = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", column)
    return re.sub(r"[^a-z0-9]+", "_", column.lower()).strip("_")


def clean_headers(headers):
    cleaned = []
    used = set()
    for header in headers:
        name = snake_case(header) or "column"
        candidate = name
        suffix = 2
        while candidate in used:
            candidate = f"{name}_{suffix}"
            suffix += 1
        cleaned.append(candidate)
        used.add(candidate)
    return cleaned


def open_url(url):
    response = requests.get(url, timeout=60, stream=True)
    try:
        response.raise_for_status()
        return response
    except Exception:
        response.close()
        raise


def get_hospital_files(catalog_url):
    with open_url(catalog_url) as response:
      datasets = response.json()

    files = []
    for dataset in datasets:
        if "Hospitals" not in dataset.get("theme", []):
            continue

        for index, resource in enumerate(dataset.get("distribution", [])):
            url = resource.get("downloadURL")
            if not url or resource.get("mediaType") != "text/csv":
                continue

            # Keep the output name stable when CMS publishes a new version.
            file_id = f"{dataset['identifier']}_{index}"
            files.append({
                "id": file_id,
                "title": dataset["title"],
                "modified": dataset["modified"],
                "url": url,
            })

    return files


def download_csv(resource, output_dir):
    target = output_dir / f"{resource['id']}.csv"
    temp = target.with_suffix(".csv.part")
    raw_file = target.with_suffix(".download")
    row_count = 0

    try:
        # Download the source file in chunks.
        with open_url(resource["url"]) as response:
            with raw_file.open("wb") as file:
                for chunk in response.iter_content(chunk_size=65536):
                    if chunk:
                        file.write(chunk)

        # Normalize headers and preserve original data values.
        with raw_file.open("r", encoding="utf-8-sig", newline="") as source:
            with temp.open("w", encoding="utf-8", newline="") as destination:
                reader = csv.reader(source)
                writer = csv.writer(destination)

                headers = next(reader, None)
                if not headers:
                    raise ValueError("CSV header is missing")

                writer.writerow(clean_headers(headers))

                for row in reader:
                    writer.writerow(row)
                    row_count += 1

        temp.replace(target)
        return row_count

    except Exception:
        temp.unlink(missing_ok=True)
        raise

    finally:
        raw_file.unlink(missing_ok=True)


def save_metadata(metadata_path, metadata):
    temp = metadata_path.with_suffix(".tmp")
    with temp.open("w", encoding="utf-8") as file:
        json.dump(metadata, file, indent=2)
    temp.replace(metadata_path)


def run_pipeline(catalog_url=CATALOG_URL, base_dir=BASE_DIR):
    output_dir = base_dir / "output"
    output_dir.mkdir(parents=True, exist_ok=True)
    metadata_path = base_dir / "metadata.json"

    metadata = {}
    if metadata_path.exists():
        with metadata_path.open(encoding="utf-8") as file:
            metadata = json.load(file)

    resources = get_hospital_files(catalog_url)
    pending = []
    for resource in resources:
        file_id = resource["id"]
        previous = metadata.get(file_id, {})
        target = output_dir / f"{file_id}.csv"

        if (target.exists()
                and previous.get("modified") == resource["modified"]
                and previous.get("url") == resource["url"]):
            continue
        pending.append(resource)

    logging.info("Found %s CSVs; %s need processing; %s skipped",
                 len(resources), len(pending), len(resources) - len(pending))

    failures = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        jobs = {
            executor.submit(download_csv, resource, output_dir): resource
            for resource in pending
        }

        for job in as_completed(jobs):
            resource = jobs[job]
            file_id = resource["id"]

            try:
                row_count = job.result()
            except Exception:
                failures += 1
                logging.exception("Failed to process %s", file_id)
                continue

            # Only the main thread updates metadata, and only after success.
            metadata[file_id] = {
                "title": resource["title"],
                "modified": resource["modified"],
                "url": resource["url"],
                "last_processed": datetime.now(timezone.utc).isoformat(),
                "row_count": row_count,
            }
            save_metadata(metadata_path, metadata)
            logging.info("Processed %s (%s rows)", file_id, row_count)

    logging.info("Run completed: %s succeeded, %s failed",
                 len(pending) - failures, failures)
    return 1 if failures else 0


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(),
                  logging.FileHandler(BASE_DIR / "pipeline.log", encoding="utf-8")],
    )
    raise SystemExit(run_pipeline())
