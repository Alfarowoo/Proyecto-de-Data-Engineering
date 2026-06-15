#!/usr/bin/env python3
"""
Real-Time Crypto Sentiment Analyzer — Dataflow Streaming Pipeline
===================================================================
Apache Beam streaming pipeline that:
  1. Reads JSON messages from Cloud Pub/Sub
  2. Parses and validates tweet data
  3. Applies VADER sentiment analysis (NLTK)
  4. Classifies as Positive / Negative / Neutral
  5. Enriches with metadata
  6. Writes results to BigQuery

Usage (local test):
    python sentiment_pipeline.py \
        --runner DirectRunner \
        --project my-project \
        --input-subscription projects/my-project/subscriptions/crypto-sentiment-sub \
        --output-table my-project:crypto_sentiment.sentiment_results \
        --streaming

Usage (Dataflow runner):
    python sentiment_pipeline.py \
        --runner DataflowRunner \
        --project my-project \
        --region us-central1 \
        --input-subscription projects/my-project/subscriptions/crypto-sentiment-sub \
        --output-table my-project:crypto_sentiment.sentiment_results \
        --temp_location gs://my-dataflow-tmp/temp \
        --staging_location gs://my-dataflow-tmp/staging \
        --streaming \
        --worker_machine_type n1-standard-1 \
        --max_num_workers 3 \
        --service_account_email dataflow-worker@my-project.iam.gserviceaccount.com

Dependencies:
    pip install apache-beam[gcp] nltk vaderSentiment
"""

from __future__ import annotations

import argparse
import json
import logging
import re
from datetime import datetime, timezone
from typing import Any

import apache_beam as beam
from apache_beam.options.pipeline_options import (
    GoogleCloudOptions,
    PipelineOptions,
    SetupOptions,
    StreamingOptions,
    StandardOptions,
    WorkerOptions,
)
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TABLE_SCHEMA = {
    "fields": [
        {"name": "id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "tweet_text", "type": "STRING", "mode": "NULLABLE"},
        {"name": "sentiment_text", "type": "STRING", "mode": "NULLABLE"},
        {"name": "processed_text", "type": "STRING", "mode": "NULLABLE"},
        {"name": "crypto_currency", "type": "STRING", "mode": "NULLABLE"},
        {"name": "symbol", "type": "STRING", "mode": "NULLABLE"},
        {"name": "sentiment_label", "type": "STRING", "mode": "REQUIRED"},
        {"name": "sentiment_compound", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "sentiment_pos", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "sentiment_neg", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "sentiment_neu", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "source", "type": "STRING", "mode": "NULLABLE"},
        {"name": "user_followers", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "is_retweet", "type": "BOOLEAN", "mode": "NULLABLE"},
        {"name": "ingestion_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "processing_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"},
    ]
}

# ---------------------------------------------------------------------------
# DoFns / Transforms
# ---------------------------------------------------------------------------


class ParseTweetFn(beam.DoFn):
    """Parse Pub/Sub message JSON into a Python dict. Drop malformed messages."""

    def process(self, element: bytes, *args, **kwargs):
        try:
            record = json.loads(element.decode("utf-8"))
            # Basic validation 
            if not isinstance(record.get("tweet_text"), str) or len(record["tweet_text"].strip()) == 0:
                return
            yield record
        except (json.JSONDecodeError, UnicodeDecodeError, TypeError):
            logger.warning("Dropping malformed message: %s", element[:200])


class CleanTextFn(beam.DoFn):
    """Normalize tweet text, preserving sentiment-bearing signals for VADER."""

    def process(self, record: dict, *args, **kwargs):
        text = record.get("tweet_text", "")

        # sentiment_text: minimal clean for VADER analysis
        # Keep punctuation, emoticons, capitalization — VADER uses ALL of these.
        sentiment_text = text
        sentiment_text = re.sub(r"https?://\S+", "", sentiment_text)  # remove URLs
        sentiment_text = re.sub(r"@\w+", "", sentiment_text)           # remove @mentions
        sentiment_text = re.sub(r"\s+", " ", sentiment_text).strip()
        record["sentiment_text"] = sentiment_text

        # processed_text: aggressive clean for storage/querying only
        processed = sentiment_text.lower()
        processed = re.sub(r"#(\w+)", r"\1", processed)          # keep hashtag words
        processed = re.sub(r"[^a-záéíóúüñ\s]", "", processed)    # letters + spaces only
        processed = re.sub(r"\s+", " ", processed).strip()
        record["processed_text"] = processed

        yield record


class AnalyzeSentimentFn(beam.DoFn):
    """
    Apply VADER sentiment analysis and classify as Positive / Negative / Neutral.

    VADER is purpose-built for social media text and works without training data
    or external API calls — ideal for a portfolio project.
    """

    def __init__(self):
        self._analyzer = None

    def setup(self):
        """Initialise the VADER analyzer once per worker (vaderSentiment ships its own lexicon)."""
        if self._analyzer is None:
            self._analyzer = SentimentIntensityAnalyzer()

    def process(self, record: dict, *args, **kwargs):
        text = record.get("sentiment_text", record.get("tweet_text", ""))
        scores = self._analyzer.polarity_scores(text)

        compound = scores["compound"]
        if compound >= 0.05:
            label = "Positive"
        elif compound <= -0.05:
            label = "Negative"
        else:
            label = "Neutral"

        now = datetime.now(timezone.utc).isoformat()

        yield {
            "id": record.get("id", ""),
            "tweet_text": record.get("tweet_text", ""),
            "sentiment_text": record.get("sentiment_text", record.get("tweet_text", "")),
            "processed_text": record.get("processed_text", ""),
            "crypto_currency": record.get("crypto_currency"),
            "symbol": record.get("symbol"),
            "sentiment_label": label,
            "sentiment_compound": compound,
            "sentiment_pos": scores["pos"],
            "sentiment_neg": scores["neg"],
            "sentiment_neu": scores["neu"],
            "source": record.get("source"),
            "user_followers": record.get("user_followers"),
            "is_retweet": record.get("is_retweet", False),
            "ingestion_timestamp": record.get("timestamp", now),
            "processing_timestamp": now,
        }


def validate_bq_row(row: dict) -> bool:
    """Filter out rows that would fail BigQuery insertion."""
    return bool(row.get("id") and row.get("sentiment_label"))


# ---------------------------------------------------------------------------
# Pipeline builder
# ---------------------------------------------------------------------------


def build_pipeline(
    pipeline: beam.Pipeline,
    input_subscription: str,
    output_table: str,
) -> beam.Pipeline:
    """Assemble the streaming pipeline transforms."""

    _ = (
        pipeline
        | "ReadFromPubSub"
        >> beam.io.ReadFromPubSub(
            subscription=input_subscription,
            with_attributes=False,
        )
        | "ParseJSON" >> beam.ParDo(ParseTweetFn())
        | "CleanText" >> beam.ParDo(CleanTextFn())
        | "AnalyzeSentiment" >> beam.ParDo(AnalyzeSentimentFn())
        | "FilterValidRows" >> beam.Filter(validate_bq_row)
        | "WriteToBigQuery"
        >> beam.io.WriteToBigQuery(
            table=output_table,
            schema=TABLE_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            insert_retry_strategy="RETRY_ON_TRANSIENT_ERROR",
        )
    )

    return pipeline


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Real-Time Crypto Sentiment — Dataflow Pipeline"
    )
    parser.add_argument(
        "--input-subscription",
        required=True,
        help="Pub/Sub subscription path, e.g. projects/my-project/subscriptions/sub",
    )
    parser.add_argument(
        "--output-table",
        required=True,
        help="BigQuery table, e.g. project:dataset.table",
    )
    return parser.parse_known_args(argv)[0]


def run() -> None:
    """Parse args, build pipeline, and execute."""

    args, beam_args = parse_args()

    pipeline_options = PipelineOptions(beam_args)

    # Enforce streaming mode
    standard_opts = pipeline_options.view_as(StandardOptions)
    standard_opts.streaming = True

    streaming_opts = pipeline_options.view_as(StreamingOptions)
    streaming_opts.update_time_based_clock = True

    # Setup pip requirements on remote workers
    setup_opts = pipeline_options.view_as(SetupOptions)
    setup_opts.save_main_session = True
    setup_opts.requirements_file = "requirements.txt"

    # Resource hints
    worker_opts = pipeline_options.view_as(WorkerOptions)
    if not worker_opts.max_num_workers:
        worker_opts.max_num_workers = 3

    project = pipeline_options.view_as(GoogleCloudOptions).project
    if not project:
        raise RuntimeError("--project is required (or set via pipeline options)")

    logger.info("Starting Crypto Sentiment Pipeline")
    logger.info("  Project:       %s", project)
    logger.info("  Subscription:  %s", args.input_subscription)
    logger.info("  Output table:  %s", args.output_table)

    with beam.Pipeline(options=pipeline_options) as pipeline:
        build_pipeline(pipeline, args.input_subscription, args.output_table)

    logger.info("Pipeline terminated.")


if __name__ == "__main__":
    run()
