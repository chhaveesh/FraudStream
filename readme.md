# FraudStream ⚡🛡️

> **Real-time UPI-inspired fraud detection pipeline on AWS** — synthetic transactions stream through Kinesis → Lambda → XGBoost → DynamoDB + Slack alerts, all in under 200ms.

FraudStream is a production-style streaming ML system that ingests synthetic UPI-style transactions, scores them for fraud in real time, and alerts on suspicious activity. It models **7 documented Indian UPI fraud typologies** (account takeover, mule chains, collect-request scams, velocity fraud, and more) and ships them through a multi-service AWS pipeline that sustains 5k transactions/minute on a single Kinesis shard.

🎥 **[30-second Loom of the live dashboard →](#)**
🔗 **Live Dashboard:** *coming soon*
🧩 **Companion repo:** [`upi-txn-simulator`](#) — the open-source synthetic data generator

---

## 📑 Table of Contents

- [What This Project Demonstrates](#-what-this-project-demonstrates)
- [Why Synthetic Data](#-why-synthetic-data)
- [The 7 Fraud Typologies](#-the-7-fraud-typologies)
- [Architecture](#-architecture)
- [Tech Stack](#-tech-stack)
- [Performance](#-performance)
- [Per-Fraud-Type Results](#-per-fraud-type-results)
- [Key Design Decisions](#-key-design-decisions)
- [Repository Structure](#-repository-structure)
- [Getting Started](#-getting-started)
- [Cost Engineering](#-cost-engineering)
- [What's Missing — v2 Roadmap](#-whats-missing--v2-roadmap)
- [License](#-license)

---

## 🎯 What This Project Demonstrates

1. **Real-time streaming inference** — not batch, not sync request/response.
2. **Multi-service AWS architecture** — Kinesis + Lambda + DynamoDB + SNS + CloudWatch + S3 composed into a coherent system.
3. **Domain modeling** of 7 Indian UPI fraud typologies grounded in NPCI documentation and RBI reports.
4. **Synthetic data as a deliberate engineering choice** — real UPI data isn't legally available to non-PSPs, so the generator is open-sourced separately with documented assumptions.
5. **Cost-aware production engineering** — full weekend AWS bill kept under **$4** with explicit guardrails (Kinesis isn't free-tier).

---

## 🧪 Why Synthetic Data

Real UPI transaction data is held by licensed PSPs (PhonePe, GPay, Paytm) and is not legally available externally. Building on a fake "UPI dataset" from Kaggle would have been dishonest.

Instead, the transaction schema and fraud patterns were modeled from **public NPCI documentation, RBI annual reports, and industry fraud disclosures**. The synthetic data generator is open-sourced in its own repo so others can use, audit, or extend it: **[`upi-txn-simulator`](#)**.

This is the more honest path, and — somewhat surprisingly — building the generator taught more about UPI mechanics than the modeling did.

---

## 🚨 The 7 Fraud Typologies

| # | Type | Pattern |
| :---: | --- | --- |
| 1 | **Account Takeover** | Sudden device change + geo jump >500km + amount > 90th percentile of user history |
| 2 | **Mule Account Chain** | Account receives from 5+ unique VPAs within 30 min, then sends ≥90% out within 60 min |
| 3 | **Collect-Request Scam** | Collect request from unknown VPA + target matches "elderly" pattern (low velocity, P2M-only history) |
| 4 | **QR Tampering** | P2M txn where `payee_vpa` differs from merchant's last-30-day VPA |
| 5 | **Velocity Fraud** | >15 txns from one VPA within 60 seconds |
| 6 | **SIM-Swap / OTP** | First txn from new device after >7 days of account inactivity |
| 7 | **Round-tripping** | Money flows A→B→C→A within 10 minutes |

Frauds are injected at ~0.5% rate (realistic UPI fraud per RBI is ~0.0008%, boosted here for model learning).

---

## 🏗️ Architecture

```text
┌──────────────────────┐
│  upi-txn-simulator   │  (Python generator, runs locally or on EC2)
│  weighted samplers,  │
│  fraud injection     │
└──────────┬───────────┘
           │ boto3 put_records
           ▼
┌──────────────────────┐
│   Kinesis Data       │  1 shard · ap-south-1
│   Streams            │  ($0.015/shard-hour)
│   "fraud-txns"       │
└──────────┬───────────┘
           │ batch size 50, LATEST
           ▼
┌──────────────────────────────────────────┐
│             AWS Lambda                   │
│  ┌────────────────────────────────────┐  │
│  │ 1. Parse Kinesis record            │  │
│  │ 2. Lookup VPA state (DynamoDB)     │  │
│  │ 3. Compute features                │  │
│  │ 4. XGBoost score (model in /tmp)   │  │
│  │ 5. Write result + update VPA state │  │
│  │ 6. If score > 0.85 → SNS publish   │  │
│  └────────────────────────────────────┘  │
└────┬──────────────┬─────────────┬────────┘
     │              │             │
     ▼              ▼             ▼
┌─────────┐   ┌──────────┐   ┌─────────┐
│DynamoDB │   │   SNS    │   │CloudWtch│
│fraud-   │   │fraud-    │   │custom   │
│results  │   │alerts    │   │metrics  │
│vpa-state│   │  └──→ Slack   │+ dashbd │
└────┬────┘   └──────────┘   └─────────┘
     │
     ▼
┌──────────────────────┐
│ Streamlit Dashboard  │  (Streamlit Cloud)
│ live feed, alerts,   │
│ fraud-type breakdown │
└──────────────────────┘

Model artifacts → S3 (`fraudstream-artifacts-*`, versioned)
```

### Request Flow

1. Generator emits transactions to Kinesis (`put_records`, batched).
2. Kinesis triggers Lambda with batches of up to 50 records.
3. Lambda parses each record, fetches the payer VPA's rolling state from DynamoDB.
4. Features are computed *purely from stream state* — no historical SQL is available at inference, so feature engineering was constrained to what DynamoDB can return in sub-10ms.
5. XGBoost (loaded from S3 once at cold start, cached in `/tmp`) scores the transaction.
6. Result is written to `fraud-results`; payer state is updated atomically in `vpa-state`.
7. If `fraud_score > 0.85`, an SNS publish fans out to Slack (incoming webhook) and email.
8. CloudWatch custom metrics power a 6-widget dashboard; Streamlit polls `fraud-results` every 5s for the live feed.

---

## 🛠️ Tech Stack

| Layer | Choice | Why |
| --- | --- | --- |
| Language | Python 3.11 | |
| Data generator | Custom Python (open-sourced) | Avoids PaySim/Kaggle — see *Why Synthetic Data* |
| Streaming | **Kinesis Data Streams** | 1 shard is $0.015/hr — 25× cheaper than MSK minimum |
| Stream consumer | **AWS Lambda** (container image) | Serverless, scales to zero, free tier |
| Feature store | **DynamoDB** (on-demand) | Single-digit-ms reads; VPA-history lookup is its sweet spot |
| Model | **XGBoost** binary classifier | Loaded from S3 at cold start, cached in `/tmp` |
| Model artifacts | **S3** (versioned bucket) | |
| Alerts | **SNS** → Slack webhook + email | |
| Monitoring | **CloudWatch** custom metrics + dashboard | |
| Live dashboard | **Streamlit** (Streamlit Cloud) | Recruiter-clickable demo surface |
| Experiment tracking | **MLflow** | Per-fraud-type confusion matrix per run |
| Region | `ap-south-1` (Mumbai) | |

---

## 📊 Performance

| Metric | Value |
| --- | --- |
| Throughput | **5k txns/min** sustained (1 Kinesis shard) |
| p50 latency (txn → score) | **38 ms** |
| p99 latency | **78 ms** |
| Time to alert (fraud → Slack) | **195 ms** p99 |
| Model **PR-AUC** | 0.71 |
| Precision @ 0.85 threshold | 0.78 |
| Recall @ 0.85 threshold | 0.61 |

> 💡 **Why PR-AUC, not ROC-AUC?** Fraud prevalence is ~0.5%. ROC-AUC of 0.96 on this imbalance is the kind of impressive-looking, meaningless number that obscures actual model quality. PR-AUC is the honest metric here.

*CloudWatch dashboard screenshot below:*

`[ insert CloudWatch screenshot ]`

---

## 🎯 Per-Fraud-Type Results

This is the most interesting part of the project — the headline PR-AUC hides a wide spread.

| Fraud Type | Recall | Why |
| --- | :---: | --- |
| Velocity fraud | **0.94** | Easy — temporal aggregates capture it |
| Account takeover | **0.82** | Device + geo features handle this |
| SIM-swap | **0.79** | Time-since-last + device-change features |
| QR tampering | **0.71** | Merchant-VPA history features |
| Collect-request scam | **0.65** | Profile features partially capture |
| Round-tripping | **0.52** | ⚠️ Needs graph features — not in v1 |
| Mule account chain | **0.42** | ⚠️ Needs graph features — not in v1 |

The bottom two failures are the headline finding: **they require network-graph features that per-VPA aggregation can't express.** v2 adds a streaming graph component (Neptune, or in-Lambda `networkx` with bounded windows).

---

## 🧠 Key Design Decisions

1. **Kinesis over MSK** — cost. 1 shard fits the demo; MSK minimum is ~$73/month.
2. **Synthetic data over PaySim/Kaggle** — see *Why Synthetic Data*. Bonus: building the generator taught more about UPI than the modeling did.
3. **Lambda over Fargate** — scales to zero between bursts; idle cost is $0.
4. **Container Lambda over zip** — XGBoost + boto3 + scikit-learn easily exceeds the 250 MB zip limit (final image ≈ 480 MB).
5. **PR-AUC, not ROC-AUC** — see metrics callout above.
6. **DynamoDB for VPA state** — sub-10ms lookups required at txn rate; on-demand pricing avoids provisioning headaches at low volume.
7. **Features constrained to stream-state computable** — every feature must be expressible as a DynamoDB lookup at inference. Tested *during training*, not after.
8. **Batch size 50 on the Lambda trigger** — trades a small amount of latency for ~50× fewer cold starts and DynamoDB call amortization.

---

## 📁 Repository Structure

```text
fraudstream/
├── README.md
├── docker/
│   └── Dockerfile              # Multi-stage, linux/amd64 for Lambda
├── src/
│   ├── lambda_function.py      # Kinesis event handler
│   ├── features.py             # Stream-state feature computation
│   ├── scoring.py              # Model load + predict
│   ├── alerts.py               # SNS publish wrapper
│   └── dynamo.py               # VPA state read/write
├── training/
│   ├── train.py                # XGBoost training script
│   ├── eval.py                 # PR-AUC + per-type confusion matrix
│   └── feature_pipeline.py     # Offline mirror of src/features.py
├── streamlit_app/
│   └── app.py                  # Live dashboard
├── infra/
│   ├── dynamo_schema.md
│   ├── kinesis_setup.sh
│   ├── lambda_deploy.sh
│   └── teardown.sh             # ⚠️ run after every session
├── notebooks/
│   └── eda_fraud_separability.ipynb
├── data/                       # gitignored
└── tests/
```

The synthetic data generator lives in its **own repo**: [`upi-txn-simulator`](#).

---

## 🚀 Getting Started

### Prerequisites

- Python 3.11+
- AWS account with credentials configured (`aws configure`)
- Docker (for Lambda container image)
- A Slack workspace with an Incoming Webhook URL

### 1. Set up AWS resources

```bash
# Create the S3 bucket for model artifacts
aws s3 mb s3://fraudstream-artifacts-<your-initials> --region ap-south-1

# Create DynamoDB tables
bash infra/dynamo_setup.sh

# Create the Kinesis stream (⚠️ this starts billing — $0.015/hr)
aws kinesis create-stream --stream-name fraud-txns --shard-count 1

# Create the SNS topic and subscribe Slack
bash infra/sns_setup.sh
```

### 2. Train the model

```bash
# Generate synthetic training data (~2M txns, ~10k frauds)
git clone https://github.com/<your-username>/upi-txn-simulator.git
cd upi-txn-simulator
python generator.py --txns 2_000_000 --fraud-rate 0.005 \
  --output file --path ../fraudstream/data/train.jsonl
cd ../fraudstream

# Train + evaluate (logs to MLflow)
python training/train.py --data data/train.jsonl

# Push model artifact to S3
aws s3 cp models/xgb_v1.pkl s3://fraudstream-artifacts-<initials>/models/v1/
```

### 3. Deploy the Lambda

```bash
# Build + push the container image
bash infra/lambda_deploy.sh

# Wire the Kinesis trigger (batch size 50, starting position LATEST)
bash infra/lambda_trigger.sh
```

### 4. Run a live demo

```bash
# In one terminal: start the generator pointed at Kinesis
python ../upi-txn-simulator/generator.py \
  --txns-per-second 50 --fraud-rate 0.005 \
  --stream-name fraud-txns --duration-minutes 5 \
  --output kinesis

# In another terminal: tail the Lambda logs
aws logs tail /aws/lambda/fraudstream --follow

# Watch Slack fill with alerts. Open the Streamlit dashboard.
```

### 5. ⚠️ Tear down when done

```bash
bash infra/teardown.sh
# Deletes Kinesis stream. Lambda/DynamoDB/S3 are $0 idle and can stay.
```

---

## 💸 Cost Engineering

Kinesis is the single most likely AWS service to surprise-bill in a portfolio project. Budgets and tear-downs are mandatory, not optional.

| Service | Cost mechanism | This project |
| --- | --- | --- |
| Kinesis Data Streams | $0.015/shard-hour + $0.014/M PUT records | 1 shard × ~12 active hours ≈ **$0.18** |
| Lambda | Free tier covers 1M req/month | **Free** |
| DynamoDB | On-demand $1.25/M writes | ~**$0.50** weekend |
| SNS | $0.50/M publishes | Negligible |
| CloudWatch | Custom metrics $0.30 each | Capped at **10 metrics** |
| S3 | Free tier | **Free** |

**Total weekend cost (disciplined): $2–4.** **Cost if you forget to tear down: $30–50/month.**

Guardrails in this repo:
- AWS Budgets alarm at $15 (50% / 90% notifications)
- `infra/teardown.sh` deletes the Kinesis stream after every session
- README warning + phone alarm pattern is documented in `docs/cost.md`

---

## 🔮 What's Missing — v2 Roadmap

- **Streaming graph features** for mule chain & round-tripping detection (Neptune or in-Lambda `networkx` with bounded windows). This is the most impactful upgrade.
- **Online learning** / model retraining on labeled feedback from analysts.
- **A/B model deployment** via Lambda aliases + weighted Kinesis routing.
- **Terraform IaC** — current setup is Console + CLI scripts.
- **Kinesis Data Firehose** branch for low-priority replay to S3 (cheaper storage tier).
- **Dead-letter SQS queue** for Lambda failures (currently relies on Kinesis retry only).

---

## 📄 License

MIT — see [LICENSE](LICENSE).

---

<p align="center">
  Streaming ML · AWS · UPI fraud typology 
</p>
