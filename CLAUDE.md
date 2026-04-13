# s3explore — Tool Description for LLMs

## What this tool does
s3explore queries S3 files directly using SQL (via chDB/ClickHouse) without requiring
any server, database, or ETL pipeline. It authenticates via AWS named SSO profiles
(or any credentials boto3 can resolve). Drop `s3explore.py` next to your notebook or
run it from the terminal.

## Dependencies
Install once: `pip install -r requirements.txt`
Requires: chdb>=2.0.2, boto3>=1.34.0, click>=8.1.0, pandas>=2.0.0

## Invocation syntax
```
python s3explore.py [--profile PROFILE] [--format table|json|csv] COMMAND S3_PATH [OPTIONS]
```

Global options apply to every command:
- `--profile` / `-p`: AWS named profile. Falls back to `AWS_PROFILE` env var.
- `--format` / `-f`: Output format — `table` (default), `json`, `csv`.

## Commands

### ls — list files at a prefix (boto3, no chDB required)
```
python s3explore.py --profile my-profile ls s3://bucket/prefix/
```
JSON output fields: `key`, `size_bytes`, `last_modified`

### schema — column names and types
```
python s3explore.py --profile my-profile schema s3://bucket/path/*.parquet
python s3explore.py --profile my-profile --format json schema s3://bucket/path/*.parquet
```

### sample — show N rows
```
python s3explore.py --profile my-profile sample s3://bucket/path/*.parquet
python s3explore.py --profile my-profile sample --rows 50 s3://bucket/path/*.parquet
```

### count — row count per file
```
python s3explore.py --profile my-profile count s3://bucket/path/*.parquet
```
Uses the ClickHouse `_file` meta-column to group by filename.

### query — run custom SQL
```
python s3explore.py --profile my-profile query s3://bucket/path/*.parquet \
  --sql "SELECT col1, count() AS n FROM {table} GROUP BY col1 ORDER BY n DESC"
```
Use `{table}` in your SQL — the tool replaces it with the full `s3(...)` call.
Escape literal braces in SQL as `{{` and `}}`.

## Output formats
| --format flag | chDB format    | Best for                        |
|---------------|----------------|---------------------------------|
| table         | PrettyCompact  | Human reading (default)         |
| json          | JSONEachRow    | LLM/pipe consumption            |
| csv           | CSVWithNames   | Export / downstream processing  |

## Supported file formats (auto-detected from extension)
| Extension       | ClickHouse format  |
|-----------------|--------------------|
| .parquet        | Parquet            |
| .json / .jsonl  | JSONEachRow        |
| .json.gz        | JSONEachRow        |
| .csv            | CSVWithNames       |
| .tsv            | TabSeparatedWithNames |
| .gz (bare)      | JSONEachRow (best-effort, warns) |

Override auto-detection with `--fmt`:
```
python s3explore.py schema s3://bucket/data/*.gz --fmt JSONEachRow
```

## Recommended workflow for LLMs
1. `ls`     — confirm files exist, check sizes
2. `schema` — understand column names and types
3. `count`  — see row distribution across files
4. `sample` — inspect representative rows
5. `query`  — targeted aggregation or extraction

## Python library usage (in notebooks)
```python
import s3explore

creds  = s3explore.get_credentials(profile="my-profile")
files  = s3explore.list_files("s3://bucket/prefix/", profile="my-profile")
schema = s3explore.get_schema("s3://bucket/data/*.parquet", creds)
rows   = s3explore.sample_rows("s3://bucket/data/*.parquet", creds, n=5)
counts = s3explore.count_per_file("s3://bucket/data/*.parquet", creds)
result = s3explore.run_user_query(
    "SELECT col1, count() AS n FROM {table} GROUP BY col1",
    "s3://bucket/data/*.parquet",
    creds,
)
```

All functions return strings (decoded query results) except `list_files` which
returns a list of dicts.

## Common errors and fixes
| Error message                        | Fix                                              |
|--------------------------------------|--------------------------------------------------|
| "No AWS credentials found"           | Run `aws sso login --profile NAME`               |
| "AWS profile X not found"            | Check `~/.aws/config`, run `aws configure sso`   |
| "Cannot detect file format"          | Add `--fmt Parquet` (or JSONEachRow, etc.)       |
| "chdb is not installed"              | Run `pip install 'chdb>=2.0.2'`                  |
| "Unknown placeholder {x} in SQL"    | Use only `{table}`; escape other braces as `{{`  |

## Public S3 buckets (no credentials)
Pass `creds=None` to library functions, or omit `--profile` when the bucket is public.
The `s3()` expression will be built without credential arguments.
