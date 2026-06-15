#!/usr/bin/env python3
"""
Real-Time Crypto Sentiment Analyzer — Producer
================================================
Simulates cryptocurrency-related tweets and publishes them to Google Cloud Pub/Sub.

Usage:
    export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account-key.json"
    python producer.py --project my-project --topic crypto-sentiment --rate 0.5

Dependencies:
    pip install google-cloud-pubsub faker 
"""

import argparse
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone
from faker import Faker 
from google.cloud import pubsub_v1

# ---------------------------------------------------------------------------
# Logging, 
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants 
# ---------------------------------------------------------------------------
CRYPTOS = {
    "Bitcoin": "BTC",
    "Ethereum": "ETH",
    "Solana": "SOL",
    "Cardano": "ADA",
    "Ripple": "XRP",
    "Polkadot": "DOT",
    "Dogecoin": "DOGE",
    "Chainlink": "LINK",
    "Avalanche": "AVAX",
    "Polygon": "POL",
}

TEMPLATES = [
    # Positive
    "{coin} is absolutely crushing it right now! 🚀 #bullish",
    "Just bought more {coin}. Best decision this week. #HODL",
    "The {coin} ecosystem keeps growing every day. Love to see it!",
    "Can't believe I didn't invest in {coin} sooner. Moon mission! 🌕",
    "{coin} looking STRONG today. Green candles everywhere! 📈",
    "Breaking: Major institutional adoption for {coin} announced! Huge!",
    "{coin} chart is beautiful. Textbook accumulation pattern.",
    "This {coin} dip was the buying opportunity of the month. Loaded up!",
    "The fundamentals of {coin} have never been stronger. Bullish AF.",
    "{coin} just flipped resistance. Next stop: new ATH!",
    "Staking {coin} is printing free money. Passive income machine.",
    "I've been in crypto 5 years and {coin} is my biggest conviction play.",
    "Network activity on {coin} just hit all-time highs. Underrated.",
    "Who else is loading {coin} before the weekend pump? 🙋",
    "{coin} solves a real problem. That's why I'm all in.",
    "Say what you want, {coin} has the best dev community right now.",
    "Accumulating {coin} while others panic. See you in 6 months.",
    "More {coin} whales appearing every day. Smart money is buying.",
    "Just checked {coin} GitHub activity. Devs are shipping NON STOP.",
    "If you're not staking {coin}, you're leaving free yield on the table.",
    "{coin} exactly at support. Textbook bounce incoming! 🎯",
    "The {coin} upgrade went flawlessly. Tech is getting better daily.",
    "Im not selling a single {coin} until we hit triple digits. Period.",
    "Love the {coin} community. Most welcoming in all of crypto.",
    "{coin} real world adoption is accelerating. Banks are noticing.",
]

TEMPLATES_NEGATIVE = [
    # Negative
    "{coin} is such a dumpster fire right now. 🔥 #rekt",
    "Sold all my {coin} at a loss. Cannot take this anymore.",
    "{coin} dev team is a joke. Zero delivery. All talk.",
    "Whoever bought {coin} at the top, my condolences.",
    "This {coin} 'upgrade' broke everything. Classic.",
    "{coin} proving once again it's just a speculative mess.",
    "Network congestion on {coin} is unbearable. Unusable.",
    "I'm so done with {coin}. Moving everything to safer assets.",
    "{coin} feeling heavy. Looks like more downside ahead. 👇",
    "Another {coin} hack? What a surprise. Not. Security is a joke.",
    "The {coin} roadmap is 2 years behind. Devs abandoned ship.",
    "Paper hands? No, just smart to cut losses on {coin}.",
    "Every time {coin} pumps, it dumps even harder. Classic trap.",
    "Bought the {coin} dip and it dipped more. And more. And more.",
    "Getting rugged by {coin} was not on my 2026 bingo card.",
    "Who still believes in {coin} at this point? Genuinely asking.",
    "Insider selling on {coin} is off the charts. Run.",
    "The gas fees on {coin} are criminal. Unusable for retail.",
    "Liquidity on {coin} is drying up fast. Big red flag.",
    "Another delay on {coin} mainnet. Shocking. Said no one ever.",
]

TEMPLATES_NEUTRAL = [
    "Just reading up on {coin} whitepaper. Interesting tech.",
    "{coin} price action is flat today. Waiting for a breakout.",
    "Anyone keeping an eye on {coin} this week?",
    "What's everyone's {coin} price prediction for EOY?",
    "Comparing {coin} vs {coin2} for a long-term hold. Thoughts?",
    "Does {coin} have a future in DeFi? Curious about opinions.",
    "Just set a price alert for {coin}. We'll see what happens.",
    "Market analysis: {coin} ranging between support and resistance.",
    "Thinking of DCA into {coin}. Anyone else doing the same?",
    "New to crypto. Is {coin} a good place to start?",
    "Can someone explain {coin} tokenomics to me?",
    "The {coin} community is having a governance vote next week.",
    "Saw a billboard about {coin} in Times Square. Mainstream?",
    "My portfolio is 60% {coin}. Working on rebalancing.",
    "Learning about {coin} smart contracts. Pretty cool stuff.",
    "Does anyone actually use {coin} for payments?",
    "Regulation update for {coin} expected next quarter. Waiting.",
    "Dollar cost averaging into {coin} every week. Boring but works.",
    "Might add {coin} to my watchlist. Research mode activated.",
    "The {coin} subreddit has some interesting DD today.",
    "Analyzing on-chain metrics for {coin}. Data looks mixed.",
    "Does {coin} have a Layer 2 solution yet? Genuine question.",
    "What wallets do you use for {coin} storage? Cold or hot?",
    "Trying to decide between {coin} and {coin2}. Halp.",
    "{coin} volatility is low today. Unusual silence.",
    "Checking {coin} order book depth. Liquidity seems decent.",
    "Just read the {coin} audit report. Standard findings.",
    "Does anyone stake {coin}? What are the current APRs?",
    "YouTube influencer talking about {coin} again. FOMO incoming?",
    "{coin} mentioned in a government report. Might be nothing.",
]

REAL_TWEETERS = [
    "@crypto_whale", "@blockchain_daily", "@defi_scholar",
    "@hodlqueen", "@satoshi_street", "@altcoin_analyst",
    "@crypto_jared", "@nft_enthusiast", "@web3_nomad",
    "@trading_titan", "@chain_god", "@metaverse_mary",
]


def build_message(fake: Faker) -> dict:
    """Generate a random simulated tweet message."""
    coin, symbol = random.choice(list(CRYPTOS.items()))
    sent_type = random.choices(
        ["positive", "negative", "neutral"], weights=[45, 25, 30], k=1
    )[0]

    if sent_type == "positive":
        text = random.choice(TEMPLATES).format(coin=coin)
    elif sent_type == "negative":
        text = random.choice(TEMPLATES_NEGATIVE).format(coin=coin)
    else:
        coin2 = random.choice(list(CRYPTOS.keys()))
        text = random.choice(TEMPLATES_NEUTRAL).format(coin=coin, coin2=coin2)

    return {
        "id": str(uuid.uuid4()),
        "tweet_text": text,
        "crypto_currency": coin,
        "symbol": symbol,
        "source": random.choice(REAL_TWEETERS),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "user_followers": random.randint(10, 500_000),
        "is_retweet": random.random() < 0.15,
    }


def publish_messages(
    project_id: str,
    topic_id: str,
    rate: float,
    max_messages: int | None = None,
) -> None:
    """Publish simulated tweet messages to Pub/Sub at a given rate (msg/sec)."""
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project_id, topic_id)
    fake = Faker()

    logger.info("Publishing to topic %s at %.2f msg/sec...", topic_path, rate)
    sent = 0

    try:
        while max_messages is None or sent < max_messages:
            message = build_message(fake)
            data = json.dumps(message).encode("utf-8")

            future = publisher.publish(
                topic_path,
                data,
                crypto=message["symbol"],
                source="crypto_simulator",
            )
            def _on_publish(future):
                logger.debug("Published: %s", future.result())

            future.add_done_callback(_on_publish)

            sent += 1
            if sent % 50 == 0:
                logger.info("Published %d messages...", sent)

            time.sleep(1.0 / rate)

    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")
    finally:
        logger.info("Total messages published: %d", sent)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Crypto tweet simulator — Pub/Sub producer"
    )
    parser.add_argument(
        "--project",
        required=True,
        help="GCP project ID",
    )
    parser.add_argument(
        "--topic",
        default="crypto-sentiment",
        help="Pub/Sub topic name (default: crypto-sentiment)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=0.5,
        help="Messages per second (default: 0.5 = 1 every 2s)",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Stop after this many messages (default: unlimited)",
    )
    args = parser.parse_args()

    publish_messages(
        project_id=args.project,
        topic_id=args.topic,
        rate=args.rate,
        max_messages=args.max_messages,
    )


if __name__ == "__main__":
    main()
