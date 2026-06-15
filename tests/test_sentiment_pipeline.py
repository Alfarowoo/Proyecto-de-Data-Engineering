#!/usr/bin/env python3
"""
Unit tests for the Real-Time Crypto Sentiment Dataflow pipeline transforms.

Usage:
    python -m pytest tests/ -v
"""

import json
import os
import sys
import unittest

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

# Add the scripts directory to the path so we can import the pipeline module
_SCRIPTS_DIR = os.path.join(os.path.dirname(__file__), "..", "scripts")
sys.path.insert(0, os.path.abspath(_SCRIPTS_DIR))

from sentiment_pipeline import (
    AnalyzeSentimentFn,
    CleanTextFn,
    ParseTweetFn,
    validate_bq_row,
)


# ---------------------------------------------------------------------------
# ParseTweetFn
# ---------------------------------------------------------------------------


class TestParseTweetFn(unittest.TestCase):
    """Test parsing and validation of Pub/Sub messages."""

    def test_valid_json_with_tweet_text(self):
        """Valid JSON containing tweet_text should yield the record."""
        record = {"tweet_text": "Bitcoin is looking great today!", "id": "abc"}
        data = json.dumps(record).encode("utf-8")

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([data])
                | beam.ParDo(ParseTweetFn())
            )
            assert_that(output, equal_to([record]))

    def test_empty_tweet_text_drops(self):
        """Empty tweet_text should be dropped."""
        record = {"tweet_text": "", "id": "abc"}
        data = json.dumps(record).encode("utf-8")

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([data])
                | beam.ParDo(ParseTweetFn())
            )
            assert_that(output, equal_to([]))

    def test_malformed_json_drops(self):
        """Malformed JSON should be dropped."""
        data = b"this is not valid json"

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([data])
                | beam.ParDo(ParseTweetFn())
            )
            assert_that(output, equal_to([]))

    def test_missing_tweet_text_drops(self):
        """Record missing tweet_text field should be dropped."""
        record = {"id": "abc"}
        data = json.dumps(record).encode("utf-8")

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([data])
                | beam.ParDo(ParseTweetFn())
            )
            assert_that(output, equal_to([]))


# ---------------------------------------------------------------------------
# CleanTextFn
# ---------------------------------------------------------------------------


class TestCleanTextFn(unittest.TestCase):
    """Test text cleaning and normalization."""

    def test_urls_removed_from_sentiment_text(self):
        """URLs should be stripped from sentiment_text."""
        record = {
            "tweet_text": "Check this out https://example.com/news and http://bit.ly/abc",
        }

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([record])
                | beam.ParDo(CleanTextFn())
            )
            def check_sentiment_text(results):
                self.assertIn("sentiment_text", results[0])
                self.assertNotIn("https://example.com/news", results[0]["sentiment_text"])
                self.assertNotIn("http://bit.ly/abc", results[0]["sentiment_text"])

            assert_that(output, check_sentiment_text)

    def test_mentions_removed_from_sentiment_text(self):
        """@mentions should be stripped from sentiment_text."""
        record = {
            "tweet_text": "Hey @crypto_whale what do you think about @satoshi_street?",
        }

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([record])
                | beam.ParDo(CleanTextFn())
            )
            def check_mentions_removed(results):
                self.assertIn("sentiment_text", results[0])
                self.assertNotIn("@crypto_whale", results[0]["sentiment_text"])
                self.assertNotIn("@satoshi_street", results[0]["sentiment_text"])

            assert_that(output, check_mentions_removed)

    def test_processed_text_is_lowercased(self):
        """processed_text should be all lowercase."""
        record = {
            "tweet_text": "BITCOIN IS THE FUTURE!!!",
        }

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([record])
                | beam.ParDo(CleanTextFn())
            )
            def check_lowercase(results):
                self.assertEqual(results[0]["processed_text"], "bitcoin is the future")

            assert_that(output, check_lowercase)

    def test_processed_text_no_punctuation(self):
        """processed_text should have no punctuation."""
        record = {
            "tweet_text": "Hello, world! How's it going? #crypto",
        }

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([record])
                | beam.ParDo(CleanTextFn())
            )
            def check_no_punctuation(results):
                text = results[0]["processed_text"]
                self.assertNotIn(",", text)
                self.assertNotIn("!", text)
                self.assertNotIn("'", text)
                self.assertNotIn("?", text)

            assert_that(output, check_no_punctuation)

    def test_hashtag_words_preserved_in_processed_text(self):
        """Hashtag words should be kept (without the #) in processed_text."""
        record = {
            "tweet_text": "I love #Bitcoin and #Ethereum #HODL",
        }

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([record])
                | beam.ParDo(CleanTextFn())
            )
            def check_hashtags(results):
                text = results[0]["processed_text"]
                self.assertIn("bitcoin", text)
                self.assertIn("ethereum", text)
                self.assertIn("hodl", text)
                self.assertNotIn("#", text)

            assert_that(output, check_hashtags)


# ---------------------------------------------------------------------------
# AnalyzeSentimentFn
# ---------------------------------------------------------------------------


class TestAnalyzeSentimentFn(unittest.TestCase):
    """Test VADER sentiment analysis classification."""

    def test_positive_sentiment(self):
        """'GREAT!!! 🚀' should yield Positive with compound > 0.05."""
        record = {
            "id": "test-001",
            "tweet_text": "This is absolutely GREAT!!! 🚀",
            "sentiment_text": "This is absolutely GREAT!!! 🚀",
            "crypto_currency": "Bitcoin",
        }

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([record])
                | beam.ParDo(AnalyzeSentimentFn())
            )
            def check_positive(results):
                self.assertEqual(results[0]["sentiment_label"], "Positive")
                self.assertGreater(results[0]["sentiment_compound"], 0.05)

            assert_that(output, check_positive)

    def test_negative_sentiment(self):
        """'terrible garbage fire 🔥' should yield Negative with compound < -0.05."""
        record = {
            "id": "test-002",
            "tweet_text": "This is terrible garbage fire 🔥",
            "sentiment_text": "This is terrible garbage fire 🔥",
            "crypto_currency": "Ethereum",
        }

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([record])
                | beam.ParDo(AnalyzeSentimentFn())
            )
            def check_negative(results):
                self.assertEqual(results[0]["sentiment_label"], "Negative")
                self.assertLess(results[0]["sentiment_compound"], -0.05)

            assert_that(output, check_negative)

    def test_neutral_sentiment(self):
        """'The sky is blue.' should yield Neutral with compound between -0.05 and 0.05."""
        record = {
            "id": "test-003",
            "tweet_text": "The sky is blue.",
            "sentiment_text": "The sky is blue.",
            "crypto_currency": "Solana",
        }

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([record])
                | beam.ParDo(AnalyzeSentimentFn())
            )
            def check_neutral(results):
                self.assertEqual(results[0]["sentiment_label"], "Neutral")
                compound = results[0]["sentiment_compound"]
                self.assertGreaterEqual(compound, -0.05)
                self.assertLessEqual(compound, 0.05)

            assert_that(output, check_neutral)

    def test_sentiment_scores_sum_to_one(self):
        """sentiment_pos + sentiment_neg + sentiment_neu should approximate 1.0."""
        record = {
            "id": "test-004",
            "tweet_text": "This is absolutely GREAT!!! 🚀",
            "sentiment_text": "This is absolutely GREAT!!! 🚀",
            "crypto_currency": "Bitcoin",
        }

        with TestPipeline() as p:
            output = (
                p
                | beam.Create([record])
                | beam.ParDo(AnalyzeSentimentFn())
            )
            def check_sum(results):
                row = results[0]
                total = row["sentiment_pos"] + row["sentiment_neg"] + row["sentiment_neu"]
                self.assertAlmostEqual(total, 1.0, places=1)

            assert_that(output, check_sum)


# ---------------------------------------------------------------------------
# validate_bq_row
# ---------------------------------------------------------------------------


class TestValidateBqRow(unittest.TestCase):
    """Test BigQuery row validation filter."""

    def test_valid_row_returns_true(self):
        """Row with id and sentiment_label should return True."""
        row = {"id": "abc", "sentiment_label": "Positive"}
        self.assertTrue(validate_bq_row(row))

    def test_missing_id_returns_false(self):
        """Row without id should return False."""
        row = {"sentiment_label": "Positive"}
        self.assertFalse(validate_bq_row(row))

    def test_missing_sentiment_label_returns_false(self):
        """Row without sentiment_label should return False."""
        row = {"id": "abc"}
        self.assertFalse(validate_bq_row(row))

    def test_empty_id_returns_false(self):
        """Row with empty id should return False."""
        row = {"id": "", "sentiment_label": "Positive"}
        self.assertFalse(validate_bq_row(row))


if __name__ == "__main__":
    unittest.main()
