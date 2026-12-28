######################################################################
#                                                                    #
#  Project Name  : Batch 16 Python Task 9                            #
#  File Name     : ingest_social_comments.py                         #
#  Author        : Dibya Dyuti Bhalla                                #
#  Created Date  : 27-12-2026                                        #
#  Modified By   : Dibya Dyuti Bhalla                                #
#  Modified Date : 27-12-2026                                        #
#  Version       : 1.0                                               #
#  Language      : Python 3.10+                                      #
#  Database      : PostgreSQL                                        #
#                                                                    #
#  Description   : Extracts public YouTube comments, cleans and      #
#                  standardizes text, quarantines invalid records,   #
#                  generates analytical features and loads the      #
#                  cleansed records into PostgreSQL.                 #
#                                                                    #
######################################################################

# Pseudocode:
# 1. Start run logging and load and validate configuration.
# 2. Connect to PostgreSQL and initialize the staging table.
# 3. Fetch YouTube comments with pagination up to the record cap.
# 4. Save the raw API responses as JSON and parse the comments.
# 5. Clean comment text, standardize fields, and remove duplicates.
# 6. Compute text metrics, separate invalid comments, and flag keywords.
# 7. Reconcile processed counts and export quarantined comments to CSV.
# 8. Replace and verify the target's staging records in one transaction.
# 9. Log final record counts, release database resources, and log run end.

import configparser
import html
import json
import logging
import random
import re
import sys
import time

from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import pandas as pd

from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


base_dir = Path(__file__).resolve().parent.parent

script_name = Path(__file__).name


RAW_COLUMNS = [
    "comment_id",
    "source_platform",
    "source_target_id",
    "author_name",
    "rating",
    "comment_date",
    "raw_text",
]


DATABASE_COLUMNS = [
    "comment_id",
    "source_platform",
    "source_target_id",
    "author_name",
    "rating",
    "comment_date",
    "cleaned_text",
    "char_count",
    "word_count",
    "keyword_flag",
]


QUARANTINE_COLUMNS = [
    "comment_id",
    "source_platform",
    "author_name",
    "raw_text",
    "rejection_reason",
]


def resolve_path(path_value):
    """Resolve configured paths against the project root."""

    path = Path(path_value)

    if path.is_absolute():
        return path

    return base_dir / path


def load_config():
    """Load application configuration."""

    config_path = (
        base_dir / "config" / "settings.ini"
    )

    config = configparser.ConfigParser(
        interpolation=None
    )

    if not config.read(
        config_path,
        encoding="utf-8",
    ):
        raise FileNotFoundError(
            f"Configuration not found: {config_path}"
        )

    required_sections = [
        "database",
        "paths",
        "extraction",
        "preprocessing",
    ]

    for section in required_sections:

        if section not in config:
            raise KeyError(
                f"Missing configuration section: {section}"
            )

    return config


def setup_directories(config):
    """Create required runtime directories."""

    paths = config["paths"]

    required_paths = [
        paths["raw_json_file"],
        paths["quarantine_csv"],
        paths["log_file"],
    ]

    for path_value in required_paths:

        resolve_path(path_value).parent.mkdir(
            parents=True,
            exist_ok=True,
        )


def setup_logging(log_file):
    """Write the same fresh execution log to the terminal and disk."""

    log_path = resolve_path(log_file)

    log_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),

            logging.FileHandler(
                log_path,
                mode="w",
                encoding="utf-8",
            ),
        ],
        force=True,
    )


def determine_log_file():
    """Find the configured log path, with a safe bootstrap fallback."""

    config_path = (
        base_dir / "config" / "settings.ini"
    )

    default_log_file = "logs/social_ingestion.log"

    bootstrap_config = configparser.ConfigParser(
        interpolation=None
    )

    try:

        if bootstrap_config.read(
            config_path,
            encoding="utf-8",
        ):

            return bootstrap_config.get(
                "paths",
                "log_file",
                fallback=default_log_file,
            )

    except (configparser.Error, KeyError, ValueError):

        # Full configuration validation is logged as the first step.
        pass

    return default_log_file


def current_timestamp():
    """Return the required human-readable execution timestamp."""

    return datetime.now().strftime(
        "%d/%m/%Y %H:%M:%S"
    )


class StepLogger:
    """Log sequential operation boundaries and exception details."""

    def __init__(self):

        self.step_number = 0

    @contextmanager
    def step(self, description):

        self.step_number += 1

        step_label = f"step_{self.step_number}"

        logging.info(
            "%s: %s started.",
            step_label,
            description,
        )

        try:

            yield

        except Exception as error:

            logging.exception(
                "%s failed with %s: %s",
                step_label,
                type(error).__name__,
                error,
            )

            raise

        else:

            logging.info(
                "%s completed successfully.",
                step_label,
            )


def validate_configuration(config):
    """Validate extraction and preprocessing parameters."""

    extraction = config["extraction"]

    preprocessing = config["preprocessing"]

    source_platform = (
        extraction["source_platform"]
        .strip()
        .upper()
    )

    if source_platform != "YOUTUBE_API":

        raise ValueError(
            "This implementation supports "
            "YOUTUBE_API only."
        )

    max_records = extraction.getint(
        "max_records"
    )

    if not 50 <= max_records <= 100:

        raise ValueError(
            "max_records must be between "
            "50 and 100."
        )

    min_delay = extraction.getfloat(
        "min_delay_sec"
    )

    max_delay = extraction.getfloat(
        "max_delay_sec"
    )

    if not 2 <= min_delay <= max_delay <= 5:

        raise ValueError(
            "Delay values must satisfy "
            "2 <= min_delay <= max_delay <= 5."
        )

    target_id = extraction["target_id"].strip()

    if not re.fullmatch(
        r"[A-Za-z0-9_-]{11}",
        target_id,
    ):
        raise ValueError(
            "Provide a valid YouTube video ID."
        )

    api_key = extraction["youtube_api_key"].strip()

    if (
        not api_key
        or api_key.startswith("REPLACE")
        or api_key.startswith("YOUR_")
    ):
        raise ValueError(
            "Configure a valid YouTube API key."
        )

    min_word_count = preprocessing.getint(
        "min_word_count"
    )

    if min_word_count < 1:

        raise ValueError(
            "min_word_count must be positive."
        )

    logging.info(
        "Configuration validation completed."
    )


def create_database_engine(config):
    """Create and test PostgreSQL connectivity."""

    database = config["database"]

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=database["user"],
        password=database["password"],
        host=database["host"],
        port=database.getint("port"),
        database=database["dbname"],
    )

    engine = create_engine(
        database_url,
        pool_pre_ping=True,
    )

    try:

        with engine.connect() as connection:

            connection.execute(
                text("select 1")
            )

    except Exception:

        engine.dispose()

        raise

    logging.info(
        "PostgreSQL connection established."
    )

    return engine


def initialize_database(engine, sql_file):
    """Initialize the social comments staging table."""

    sql_path = resolve_path(sql_file)

    if not sql_path.exists():

        raise FileNotFoundError(
            f"SQL file not found: {sql_path}"
        )

    sql_script = sql_path.read_text(
        encoding="utf-8"
    )

    with engine.begin() as connection:

        connection.exec_driver_sql(
            sql_script
        )

    logging.info(
        "Database schema initialized using %s",
        sql_path,
    )


def create_youtube_client(api_key):
    """Initialize the YouTube Data API client."""

    youtube = build(
        "youtube",
        "v3",
        developerKey=api_key,
        cache_discovery=False,
    )

    logging.info(
        "YouTube API client initialized."
    )

    return youtube


def extract_youtube_comments(config):
    """Extract comments using controlled API pagination."""

    extraction = config["extraction"]

    api_key = extraction[
        "youtube_api_key"
    ].strip()

    target_id = extraction[
        "target_id"
    ].strip()

    max_records = extraction.getint(
        "max_records"
    )

    min_delay = extraction.getfloat(
        "min_delay_sec"
    )

    max_delay = extraction.getfloat(
        "max_delay_sec"
    )

    youtube = create_youtube_client(
        api_key
    )

    raw_pages = []

    fetched_count = 0

    request_count = 0

    next_page_token = None

    seen_page_tokens = set()

    logging.info(
        "Extraction started | Platform: YOUTUBE_API | "
        "Target: %s | Max Cap: %s",
        target_id,
        max_records,
    )

    try:

        while fetched_count < max_records:

            remaining_records = (
                max_records - fetched_count
            )

            page_size = min(
                20,
                remaining_records,
            )

            request_parameters = {
                "part": "snippet",
                "videoId": target_id,
                "maxResults": page_size,
                "textFormat": "html",
                "order": "time",
            }

            if next_page_token:

                request_parameters[
                    "pageToken"
                ] = next_page_token

            request_count += 1

            logging.info(
                "API request %s | Requested records: %s",
                request_count,
                page_size,
            )

            try:

                response = (
                    youtube.commentThreads()
                    .list(**request_parameters)
                    .execute(num_retries=0)
                )

            except HttpError as error:

                status_code = error.resp.status

                logging.error(
                    "YouTube API request failed | "
                    "HTTP status: %s",
                    status_code,
                )

                # Avoid exposing request URLs containing
                # API credentials in application logs.
                raise RuntimeError(
                    f"YouTube API failed with "
                    f"HTTP status {status_code}."
                ) from None

            items = response.get(
                "items",
                [],
            )

            raw_pages.append(response)

            fetched_count += len(items)

            logging.info(
                "API request %s completed | "
                "Received: %s | Total fetched: %s",
                request_count,
                len(items),
                fetched_count,
            )

            if not items:

                logging.warning(
                    "API returned an empty page."
                )

                break

            next_page_token = response.get(
                "nextPageToken"
            )

            if fetched_count >= max_records:

                break

            if not next_page_token:

                logging.info(
                    "No additional pages available."
                )

                break

            if next_page_token in seen_page_tokens:

                raise RuntimeError(
                    "Repeated pagination token detected."
                )

            seen_page_tokens.add(
                next_page_token
            )

            delay = random.uniform(
                min_delay,
                max_delay,
            )

            logging.info(
                "Waiting %.2f seconds before "
                "the next API request.",
                delay,
            )

            time.sleep(delay)

    finally:

        youtube.close()

    if fetched_count == 0:

        raise RuntimeError(
            "No comments were extracted."
        )

    if fetched_count < max_records:

        logging.warning(
            "Requested %s records but only %s "
            "were available.",
            max_records,
            fetched_count,
        )

    if fetched_count < 50:

        logging.warning(
            "Fewer than 50 comments were available. "
            "Select another video to meet the lab volume."
        )

    logging.info(
        "Extraction completed | Fetched: %s | "
        "Network requests: %s",
        fetched_count,
        request_count,
    )

    return raw_pages, fetched_count


def save_raw_json(raw_pages, output_path):
    """Preserve the unprocessed API responses."""

    output_path = resolve_path(
        output_path
    )

    with output_path.open(
        mode="w",
        encoding="utf-8",
    ) as json_file:

        json.dump(
            raw_pages,
            json_file,
            ensure_ascii=False,
            indent=4,
        )

    logging.info(
        "Raw JSON snapshot saved to %s",
        output_path,
    )


def parse_youtube_comments(
    raw_pages,
    target_id,
):
    """Convert nested API responses into tabular records."""

    records = []

    for page in raw_pages:

        for item in page.get(
            "items",
            [],
        ):

            thread_snippet = item.get(
                "snippet",
                {},
            )

            top_comment = thread_snippet.get(
                "topLevelComment",
                {},
            )

            comment_snippet = top_comment.get(
                "snippet",
                {},
            )

            comment_id = top_comment.get(
                "id"
            )

            if not comment_id:

                raise ValueError(
                    "API record is missing comment_id."
                )

            raw_text = comment_snippet.get(
                "textDisplay",
                comment_snippet.get(
                    "textOriginal",
                    "",
                ),
            )

            records.append({
                "comment_id": comment_id,

                "source_platform":
                    "YOUTUBE_API",

                "source_target_id":
                    target_id,

                "author_name":
                    comment_snippet.get(
                        "authorDisplayName"
                    ),

                "rating": None,

                "comment_date":
                    comment_snippet.get(
                        "publishedAt"
                    ),

                "raw_text": raw_text,
            })

    comments_df = pd.DataFrame(
        records,
        columns=RAW_COLUMNS,
    )

    logging.info(
        "Converted %s JSON records into a DataFrame.",
        len(comments_df),
    )

    return comments_df


def normalize_text(comments_df):
    """Remove HTML, URLs and unwanted control characters."""

    cleaned_text = (
        comments_df["raw_text"]
        .astype("string")
        .fillna("")
    )

    # Decode HTML entities such as &amp; and &nbsp;.
    cleaned_text = cleaned_text.map(
        html.unescape
    )

    # Remove HTML elements.
    cleaned_text = cleaned_text.str.replace(
        r"<[^>]+>",
        " ",
        regex=True,
    )

    # Remove URL hyperlinks.
    cleaned_text = cleaned_text.str.replace(
        r"https?://\S+|www\.\S+",
        " ",
        case=False,
        regex=True,
    )

    # Replace literal escape sequences.
    cleaned_text = cleaned_text.str.replace(
        r"\\[nrt]",
        " ",
        regex=True,
    )

    # Replace non-printable ASCII control characters.
    cleaned_text = cleaned_text.str.replace(
        r"[\x00-\x1F\x7F]",
        " ",
        regex=True,
    )

    # Collapse repeated whitespace.
    cleaned_text = cleaned_text.str.replace(
        r"\s+",
        " ",
        regex=True,
    )

    comments_df["cleaned_text"] = (
        cleaned_text.str.strip()
    )

    return comments_df


def normalize_authors(comments_df):
    """Standardize author names."""

    comments_df["author_name"] = (
        comments_df["author_name"]
        .astype("string")
        .fillna("")
        .str.strip()
        .replace("", "ANONYMOUS")
        .str.slice(0, 150)
    )

    return comments_df


def normalize_dates(comments_df):
    """Convert mixed date formats into standard dates."""

    parsed_dates = pd.to_datetime(
        comments_df["comment_date"],
        format="mixed",
        errors="coerce",
        utc=True,
    )

    invalid_date_count = int(
        parsed_dates.isna().sum()
    )

    if invalid_date_count > 0:

        logging.warning(
            "%s missing or invalid dates "
            "will be stored as NULL.",
            invalid_date_count,
        )

    comments_df["comment_date"] = (
        parsed_dates.dt.date
    )

    return comments_df


def remove_duplicates(comments_df):
    """Remove duplicate comments using comment_id."""

    original_count = len(
        comments_df
    )

    comments_df = (
        comments_df.drop_duplicates(
            subset=["comment_id"],
            keep="first",
        )
        .copy()
        .reset_index(drop=True)
    )

    duplicate_count = (
        original_count - len(comments_df)
    )

    logging.info(
        "Duplicate records removed: %s",
        duplicate_count,
    )

    return comments_df, duplicate_count


def calculate_text_metrics(comments_df):
    """Calculate character and word counts."""

    comments_df["char_count"] = (
        comments_df["cleaned_text"]
        .str.len()
        .astype("int64")
    )

    comments_df["word_count"] = (
        comments_df["cleaned_text"]
        .str.split()
        .str.len()
        .astype("int64")
    )

    return comments_df


def validate_comments(
    comments_df,
    min_word_count,
):
    """Assign rejection reasons and partition records."""

    comments_df["rejection_reason"] = ""

    empty_text = (
        comments_df["cleaned_text"] == ""
    )

    comments_df.loc[
        empty_text,
        "rejection_reason",
    ] = "EMPTY_TEXT"

    too_short = (
        comments_df["word_count"]
        < min_word_count
    )

    comments_df.loc[
        too_short
        & (
            comments_df["rejection_reason"]
            == ""
        ),
        "rejection_reason",
    ] = "TOO_SHORT_SPAM"

    valid_df = comments_df[
        comments_df["rejection_reason"] == ""
    ].copy()

    quarantine_df = comments_df[
        comments_df["rejection_reason"] != ""
    ].copy()

    logging.info(
        "Data quality validation completed | "
        "Valid: %s | Quarantined: %s",
        len(valid_df),
        len(quarantine_df),
    )

    rejection_counts = (
        quarantine_df["rejection_reason"]
        .value_counts()
    )

    for reason, count in rejection_counts.items():

        logging.info(
            "Quarantine reason: %s | Count: %s",
            reason,
            count,
        )

    return valid_df, quarantine_df


def export_quarantine(
    quarantine_df,
    output_path,
):
    """Export rejected comments to a CSV file."""

    output_path = resolve_path(
        output_path
    )

    quarantine_df[
        QUARANTINE_COLUMNS
    ].to_csv(
        output_path,
        mode="w",
        index=False,
        encoding="utf-8",
    )

    logging.info(
        "Exported %s quarantined records to %s",
        len(quarantine_df),
        output_path,
    )


def generate_keyword_flags(
    valid_df,
    keywords,
):
    """Generate case-insensitive keyword indicators."""

    keyword_list = [
        keyword.strip()

        for keyword in keywords.split(",")

        if keyword.strip()
    ]

    if not keyword_list:

        valid_df["keyword_flag"] = False

        return valid_df

    escaped_keywords = [
        re.escape(keyword)

        for keyword in keyword_list
    ]

    keyword_pattern = (
        r"\b(?:"
        + "|".join(escaped_keywords)
        + r")\b"
    )

    valid_df["keyword_flag"] = (
        valid_df["cleaned_text"]
        .str.contains(
            keyword_pattern,
            case=False,
            regex=True,
            na=False,
        )
        .astype(bool)
    )

    logging.info(
        "Keyword feature generated | "
        "Flagged comments: %s",
        int(
            valid_df["keyword_flag"].sum()
        ),
    )

    return valid_df


def preprocess_comments(
    comments_df,
    config,
):
    """Coordinate cleansing and feature engineering."""

    preprocessing = config[
        "preprocessing"
    ]

    min_word_count = preprocessing.getint(
        "min_word_count"
    )

    keywords = preprocessing[
        "flag_keywords"
    ]

    comments_df = normalize_text(
        comments_df
    )

    comments_df = normalize_authors(
        comments_df
    )

    comments_df = normalize_dates(
        comments_df
    )

    comments_df, duplicate_count = (
        remove_duplicates(
            comments_df
        )
    )

    comments_df = calculate_text_metrics(
        comments_df
    )

    valid_df, quarantine_df = (
        validate_comments(
            comments_df,
            min_word_count,
        )
    )

    valid_df = generate_keyword_flags(
        valid_df,
        keywords,
    )

    final_df = valid_df[
        DATABASE_COLUMNS
    ].copy()

    return (
        final_df,
        quarantine_df,
        duplicate_count,
    )


def verify_reconciliation(
    fetched_rows,
    loaded_rows,
    quarantined_rows,
    duplicate_rows,
):
    """Verify that all extracted records are accounted for."""

    accounted_rows = (
        loaded_rows
        + quarantined_rows
        + duplicate_rows
    )

    if fetched_rows != accounted_rows:

        logging.error(
            "Audit Reconciliation | Fetched: %s | "
            "Loaded: %s | Quarantined: %s | "
            "Duplicates: %s | Status: UNBALANCED",
            fetched_rows,
            loaded_rows,
            quarantined_rows,
            duplicate_rows,
        )

        raise RuntimeError(
            "Record reconciliation failed."
        )


def load_comments_to_database(
    engine,
    final_df,
    source_platform,
    target_id,
):
    """Atomically replace comments for the current target."""

    parameters = {
        "source_platform": source_platform,
        "target_id": target_id,
    }

    with engine.begin() as connection:

        delete_result = connection.execute(
            text("""
                delete from stg_social_comments
                where source_platform = :source_platform
                  and source_target_id = :target_id
            """),
            parameters,
        )

        logging.info(
            "Previous target records removed: %s",
            delete_result.rowcount,
        )

        if not final_df.empty:

            final_df.to_sql(
                name="stg_social_comments",
                con=connection,
                if_exists="append",
                index=False,
                method="multi",
            )

        loaded_count = connection.execute(
            text("""
                select count(*)
                from stg_social_comments
                where source_platform = :source_platform
                  and source_target_id = :target_id
            """),
            parameters,
        ).scalar_one()

        if loaded_count != len(final_df):

            raise RuntimeError(
                "Database record count mismatch."
            )

        invalid_metrics = connection.execute(
            text("""
                select count(*)
                from stg_social_comments
                where source_platform = :source_platform
                  and source_target_id = :target_id
                  and (
                      char_count <> char_length(cleaned_text)
                      or word_count < 1
                  )
            """),
            parameters,
        ).scalar_one()

        if invalid_metrics != 0:

            raise RuntimeError(
                "Database text metric verification failed."
            )

    logging.info(
        "Successfully loaded %s cleansed records "
        "into stg_social_comments.",
        loaded_count,
    )

    return loaded_count


def main():
    """Control the complete ingestion pipeline."""

    engine = None

    start_time = time.perf_counter()

    exit_code = 0

    setup_logging(
        determine_log_file()
    )

    logging.info(
        "%s_started_%s",
        script_name,
        current_timestamp(),
    )

    steps = StepLogger()

    try:

        with steps.step(
            "Load configuration and create runtime directories"
        ):

            config = load_config()

            setup_directories(config)

        with steps.step(
            "Validate extraction and preprocessing parameters"
        ):

            validate_configuration(config)

        with steps.step(
            "Establish the PostgreSQL connection"
        ):

            engine = create_database_engine(
                config
            )

        with steps.step(
            "Initialize the database schema"
        ):

            initialize_database(
                engine,
                config["paths"]["sql_init_file"],
            )

        with steps.step(
            "Extract public YouTube comments"
        ):

            raw_pages, fetched_rows = (
                extract_youtube_comments(
                    config
                )
            )

        with steps.step(
            "Save the raw API response"
        ):

            save_raw_json(
                raw_pages,
                config["paths"]["raw_json_file"],
            )

        with steps.step(
            "Parse, clean, validate and enrich comments"
        ):

            target_id = (
                config["extraction"]["target_id"]
                .strip()
            )

            source_platform = (
                config["extraction"]["source_platform"]
                .strip()
                .upper()
            )

            comments_df = parse_youtube_comments(
                raw_pages,
                target_id,
            )

            if len(comments_df) != fetched_rows:

                raise RuntimeError(
                    "Raw JSON parsing count mismatch."
                )

            (
                final_df,
                quarantine_df,
                duplicate_rows,
            ) = preprocess_comments(
                comments_df,
                config,
            )

            quarantined_rows = len(
                quarantine_df
            )

        with steps.step(
            "Reconcile processed records and export quarantine data"
        ):

            verify_reconciliation(
                fetched_rows,
                len(final_df),
                quarantined_rows,
                duplicate_rows,
            )

            export_quarantine(
                quarantine_df,
                config["paths"]["quarantine_csv"],
            )

        with steps.step(
            "Load cleansed comments into PostgreSQL"
        ):

            loaded_rows = load_comments_to_database(
                engine,
                final_df,
                source_platform,
                target_id,
            )

        with steps.step(
            "Verify final record reconciliation"
        ):

            verify_reconciliation(
                fetched_rows,
                loaded_rows,
                quarantined_rows,
                duplicate_rows,
            )

            logging.info(
                "Audit Reconciliation: "
                "Fetched (%s) == Loaded (%s) + "
                "Quarantined (%s) + Duplicates (%s). "
                "Status: BALANCED",
                fetched_rows,
                loaded_rows,
                quarantined_rows,
                duplicate_rows,
            )

    except Exception as error:

        exit_code = 1

        logging.error(
            "%s execution failed with %s: %s",
            script_name,
            type(error).__name__,
            error,
        )

    finally:

        elapsed_time = (
            time.perf_counter()
            - start_time
        )

        if engine is not None:

            try:

                with steps.step(
                    "Release database resources"
                ):

                    engine.dispose()

            except Exception:

                exit_code = 1

        logging.info(
            "Execution time: %.2f seconds",
            elapsed_time,
        )

        logging.info(
            "%s_ended_%s",
            script_name,
            current_timestamp(),
        )

        logging.shutdown()

    return exit_code


if __name__ == "__main__":
    sys.exit(main())
