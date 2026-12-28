# Batch 16 Social Comments

This Python pipeline fetches public YouTube comments, saves the raw API
responses, and cleans and validates the comments before loading them into
PostgreSQL. Rejected comments are exported to a quarantine CSV.

## Run locally

You need Python 3.10 or later, a PostgreSQL database, and a YouTube Data API
key. From the repository root, run these PowerShell commands:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item config/settings.example.ini config/settings.ini
```

Set the database connection, API key, and YouTube video ID in
`config/settings.ini`. The database user needs permission to create and write
to the `stg_social_comments` staging table.

```powershell
.\.venv\Scripts\python.exe src/ingest_social_comments.py
```

By default, the script writes raw JSON and quarantine CSV files to `output/`
and starts a fresh log at `logs/social_ingestion.log` for each run. Git ignores
the local settings file, logs, and generated output.
