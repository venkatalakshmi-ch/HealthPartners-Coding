# CMS Hospital Data Pipeline - Q13

## Overview

This script retrieves dataset metadata from the CMS API, filters
datasets under the Hospitals theme, and downloads CSV files in
parallel.

Column names are converted to snake_case without changing the
original data values. Modification dates and download URLs are
stored locally to avoid downloading unchanged files.

## Implementation

- Used requests for API calls and CSV downloads.
- Used ThreadPoolExecutor with six workers for parallel processing.
- Handled duplicate and empty column names.
- Used temporary files to prevent incomplete file replacement.
- Updated metadata only after successful processing.
- Added logging to track processing results and errors.

## How to Run

Install the dependency:

```bash
pip install -r requirements.txt
```

Run the script:

```bash
python Health_Partners_13.py
```

## Generated Files

- `output/` - Processed CSV files.
- `metadata.json` - Dataset metadata and processing details.
- `pipeline.log` - Execution logs.

## Testing

I tested the script locally on macOS.

| Test | Processed | Skipped | Failed |
|---|---:|---:|---:|
| Initial run | 77 | 0 | 0 |
| Second run | 0 | 77 | 0 |
| Simulated modification date change | 1 | 76 | 0 |
| Final run | 0 | 77 | 0 |

I also verified the column names in a sample CSV file and
checked the stored metadata.

## Daily Scheduling

### Windows

Create a daily task using Windows Task Scheduler. Set the
program to the Python executable and pass the full script
path as an argument.

### Linux

Run `crontab -e` and add a daily schedule. For example,
to execute the script at 2 AM:

```bash
0 2 * * * /usr/bin/python3 /path/to/Health_Partners_13.py
```

Replace the paths with the actual Python executable and
script locations.

Scheduling on Windows and Linux has not been tested.

## Data Source

https://data.cms.gov/provider-data/
