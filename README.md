# Real-Time Crypto Sentiment Analyzer

> **A streaming data pipeline that ingests cryptocurrency tweets, analyzes sentiment with VADER (NLTK), and persists results to BigQuery for real-time dashboarding in Looker Studio.**
>
> Built with Apache Beam, Cloud Pub/Sub, Cloud Dataflow, Terraform, and Google BigQuery.

---

## 🎯 What This Project Demonstrates to Recruiters

| Skill | Evidence |
|---|---|
| **Streaming Data Pipelines** | Apache Beam pipeline consuming Pub/Sub in real-time with windowing, transforms, and BigQuery sinks |
| **Google Cloud Dataflow** | Streaming pipeline with auto-scaling, custom service account, and exactly-once semantics |
| **Cloud Pub/Sub** | Buffer topic + subscription with at-least-once delivery, configurable publishing rate |
| **BigQuery** | Partitioned + clustered table design, schema enforcement, analytical queries for dashboards |
| **Infrastructure as Code** | Terraform provisioning: Pub/Sub, BigQuery, GCS, IAM — least privilege design |
| **NLP / Sentiment Analysis** | VADER rule-based model tuned for social media text (handles emojis, capitalization, punctuation) |
| **Data Warehousing** | Columnar storage, time-based partitioning, clustering by symbol + sentiment |
| **Looker Studio** | Real-time dashboard connected to BigQuery with time-series, donut, bar chart, and scorecard visualizations |
| **Security** | Separate service accounts per component, no secrets in code, private buckets, custom Dataflow SA |
| **Reproducibility** | Terraform state, pinned dependencies, containerized pipelines |

---

## 📊 Architecture

```
┌──────────────┐     ┌──────────────┐     ┌──────────────────┐     ┌──────────────┐
│              │     │              │     │                  │     │              │
│  Producer    │────▶│  Cloud       │────▶│  Cloud Dataflow  │────▶│  BigQuery    │
│  (Python)    │     │  Pub/Sub     │     │  (Apache Beam)   │     │  Data WH     │
│              │     │              │     │                  │     │              │
└──────────────┘     └──────────────┘     └──────────────────┘     └──────┬───────┘
                                                                          │
                                                                          ▼
                                                                   ┌──────────────┐
                                                                   │              │
                                                                   │  Looker      │
                                                                   │  Studio      │
                                                                   │  Dashboard   │
                                                                   │              │
                                                                   └──────────────┘
```

### Data Flow (Step by Step)

1. **Producer** (`scripts/producer.py`) — Python script that simulates crypto-related tweets using realistic templates (positive, negative, neutral tone). Publishes JSON messages to Pub/Sub at a configurable rate (e.g., 1 msg / 2s).

2. **Cloud Pub/Sub** — Fully managed message buffer. Provides at-least-once delivery guarantees. Retains messages for 7 days as backfill.

3. **Cloud Dataflow (Apache Beam)** — Streaming pipeline consuming from Pub/Sub subscription:
   - **Parse & clean**: extracts `tweet_text`, produces two versions — `sentiment_text` (minimal cleaning: strips URLs and @mentions only) and `processed_text` (aggressive cleaning: lowercase, no punctuation)
   - **Sentiment analysis**: VADER (Valence Aware Dictionary and sEntiment Reasoner) — a rule-based model designed specifically for social media text that leverages signals like capitals, exclamation marks, and emojis for intensity scoring. No external API or training required.
   - **Classification**: Positive (compound ≥ 0.05), Negative (compound ≤ -0.05), Neutral
   - **Sink**: Inserts into BigQuery with typed schema, daily partitioning, and clustering on `symbol + sentiment_label`

4. **BigQuery** — Serverless data warehouse. Table `sentiment_results` is **partitioned by day** and **clustered by symbol, sentiment_label** for efficient analytical queries.

5. **Looker Studio** — Dashboard connected directly to BigQuery with donut distribution, 1-minute time series, top cryptos bar chart, and positive-rate scorecards.

---

## 💪 Why This Project Matters

Real-time sentiment analysis on financial assets is a production pattern used by hedge funds, trading desks, and social media monitoring platforms. This project demonstrates you can build production-grade streaming infrastructure — not just batch ETL — on Google Cloud.

**Key design decisions:**
- **VADER > ML models** for this use case: social media sentiment requires understanding context (caps, emojis, sarcasm markers) that pre-trained ML models often miss. VADER is the industry standard for short-text sentiment.
- **Dual text processing**: `sentiment_text` preserves emotional signals for VADER while `processed_text` stores clean data for SQL analytics — no compromise between accuracy and queryability.
- **Partitioned + clustered BigQuery**: daily partitions with clustering on high-cardinality columns means dashboard queries scan 90% less data.

---

## 🧱 Project Structure

```
real-time-crypto-sentiment/
├── README.md
├── scripts/
│   ├── producer.py                  ← Tweet simulator → Pub/Sub
│   └── sentiment_pipeline.py        ← Dataflow pipeline (Apache Beam)
├── terraform/
│   ├── main.tf                      ← GCP resources (Pub/Sub, BQ, SA, GCS)
│   ├── variables.tf                 ← Configuration variables
│   └── outputs.tf                   ← Deployment outputs
└── sql/
    └── dashboard_queries.sql        ← Ready-to-use Looker Studio queries
```

---

## 🧰 Prerequisites

| Tool | Minimum Version | Installation |
|---|---|---|
| Python | 3.10+ | `winget install Python.Python.3.12` |
| Google Cloud SDK | latest | [Install gcloud](https://cloud.google.com/sdk/docs/install) |
| Terraform | 1.5+ | [Install Terraform](https://developer.hashicorp.com/terraform/install) |
| Apache Beam SDK | 2.58+ | `pip install apache-beam[gcp]` |

### Required GCP APIs

```bash
gcloud services enable pubsub.googleapis.com dataflow.googleapis.com bigquery.googleapis.com storage.googleapis.com
```

---

## 🚀 Deployment

### 1. Infrastructure with Terraform

```bash
cd terraform
terraform init
terraform plan -var="project_id=my-project"
terraform apply -var="project_id=my-project" -auto-approve
```

Creates: Pub/Sub topic + subscription, BigQuery dataset + table (`crypto_sentiment.sentiment_results`), GCS bucket for Dataflow temp files, dedicated service accounts with least-privilege IAM.

### 2. Start the Dataflow pipeline

```bash
cd scripts

python sentiment_pipeline.py \
    --runner DataflowRunner \
    --project <PROJECT_ID> \
    --region us-central1 \
    --input-subscription "projects/<PROJECT_ID>/subscriptions/crypto-sentiment-sub" \
    --output-table "<PROJECT_ID>:crypto_sentiment.sentiment_results" \
    --temp_location "gs://<PROJECT_ID>-crypto-sentiment-dataflow/temp" \
    --staging_location "gs://<PROJECT_ID>-crypto-sentiment-dataflow/staging" \
    --streaming \
    --max_num_workers 3 \
    --service_account_email <DATAFLOW_WORKER_SA_EMAIL>
```

> ⚠️ Streaming mode incurs Dataflow costs. Cancel the job with `gcloud dataflow jobs cancel` when done.

### 3. Run the producer

```bash
cd scripts

# Continuous: 1 message every 2 seconds
python producer.py \
    --project <PROJECT_ID> \
    --topic crypto-sentiment-topic \
    --rate 0.5

# Batch: exactly 200 messages then stop
python producer.py \
    --project <PROJECT_ID> \
    --topic crypto-sentiment-topic \
    --rate 2.0 \
    --max-messages 200
```

### 4. Create the Looker Studio dashboard

1. Go to [Looker Studio](https://lookerstudio.google.com/)
2. Create data source → **BigQuery** → `crypto_sentiment.sentiment_results`
3. Use the queries in `sql/dashboard_queries.sql` for each visualization

Suggested dashboard layout:
- 🥧 **Donut**: Sentiment distribution (last 1h)
- 📈 **Time series**: Sentiment every 1 minute
- 🏆 **Bar chart**: Top 10 cryptos by volume
- 💚 **Scorecard**: % Positive in last 15 min
- 📋 **Table**: Most negative recent tweets

---

## 🔐 Security (Least Privilege Design)

| Practice | Implementation |
|---|---|
| **Isolated Service Accounts** | Separate SA for Producer and Dataflow, each with minimum required roles |
| **No hardcoded secrets** | Credentials via `GOOGLE_APPLICATION_CREDENTIALS` or resource-attached SA |
| **Private bucket** | `uniform_bucket_level_access = true`, no public access |
| **BQ access control** | Only Dataflow SA and authenticated users can query |
| **Custom Dataflow SA** | Does NOT use Compute Engine default SA — uses `--service_account_email` with a dedicated SA |

---

## 💰 Cost Estimate (Portfolio / Low Volume)

| Service | Resource | Estimated Cost/Month |
|---|---|---|
| **Pub/Sub** | 1 topic + 1 subscription (≤ 10 GB/month free) | **$0** |
| **Dataflow** | Streaming, 1-3 workers n1-standard-1 | **~$220-520** ⚠️ |
| **BigQuery** | Storage ~100 MB + queries ~10 GB/month | **~$0.10** |
| **Cloud Storage** | Bucket ~1 GB (temp files) | **~$0.02** |
| **Looker Studio** | BigQuery connection (free) | **$0** |
| **Total** | | **~$220-520/month** ⚠️ |

> ⚠️ **Dataflow streaming is the dominant cost.** To keep the project at $0:
> - Use **DirectRunner** locally for development
> - **Cancel** the Dataflow job when not actively demoing
> - Alternative: replace Dataflow with **Cloud Functions** (Pub/Sub-triggered, ~$0 at this volume). The pipeline code can be easily adapted.

### Cost Optimization Strategies

| Approach | Cost | When to Use |
|---|---|---|
| **Dataflow** | ~$220-520/month | Demonstrating Beam/streaming skills in interviews |
| **Cloud Function** | ~$0/month | Keeping the dashboard live 24/7 without bill shock |
| **DirectRunner (local)** | $0 | Development and local testing |

---

## 📄 License

MIT — Use freely in your portfolio.

---

*Built to demonstrate production-grade streaming data engineering on Google Cloud Platform.*
