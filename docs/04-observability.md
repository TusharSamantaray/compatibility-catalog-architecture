# 04 · Monitoring & Observability Spec

> How we know the catalog is healthy, how we find out fast when it isn't, and how we prove the freshness and correctness promises in the [spec](02-spec.md#3-non-functional-requirements). Builds on [Design §11](03-design-doc.md#11-observability--slos).

## Contents
1. [Principles](#1-principles)
2. [Telemetry architecture](#2-telemetry-architecture)
3. [SLIs and SLOs](#3-slis-and-slos)
4. [Golden signals per component](#4-golden-signals-per-component)
5. [Freshness: end-to-end canaries](#5-freshness-end-to-end-canaries)
6. [Data-quality monitoring](#6-data-quality-monitoring)
7. [Distributed tracing](#7-distributed-tracing)
8. [Structured logging](#8-structured-logging)
9. [Alerting & error budgets](#9-alerting--error-budgets)
10. [Dashboards](#10-dashboards)
11. [Incident response & runbooks](#11-incident-response--runbooks)
12. [Deploy safety: alarm-gated rollout](#12-deploy-safety-alarm-gated-rollout)
13. [Capacity & cost monitoring](#13-capacity--cost-monitoring)
14. [Implementation in CDK](#14-implementation-in-cdk)

---

## 1. Principles

1. **Start from the customer symptom, not the box.** Page on what a shopper feels: errors, latency, stale price, wrong compatibility. CPU is a dashboard metric, not a page.
2. **Measure p99 per endpoint, never the average.** An average hides the slow tail.
3. **Async paths need their own signals.** A queue doesn't return a 500 error. Instead we watch **age of oldest message**, **DLQ depth** and **end-to-end freshness**. A DLQ nobody watches is a silent data-loss bug.
4. **Data correctness is observable.** Compatibility and price quality get SLIs like latency does.
5. **Every alarm has an owner and a runbook.** If an alarm has neither, delete it.
6. **The same telemetry gates deploys.** Alarms that page humans also roll back pipelines.

## 2. Telemetry architecture

```mermaid
flowchart LR
  subgraph Sources
    CF[CloudFront<br/>standard + real-time logs]
    WAF[WAF logs]
    APIGW[API Gateway / ALB<br/>access logs + metrics]
    SVC[ECS services & Lambdas<br/>Powertools: logs · metrics · traces]
    DDB[DynamoDB / DAX<br/>CloudWatch metrics]
    OS[OpenSearch<br/>cluster + slow logs]
    Q[SQS / DLQ / Pipes / Step Functions<br/>CloudWatch metrics]
    RUM[CloudWatch RUM<br/>Core Web Vitals]
    SYN[CloudWatch Synthetics<br/>canaries]
  end

  subgraph Collect["Collect (OTel / ADOT + EMF)"]
    EMF[Embedded Metric Format]
    XR[X-Ray / OTel traces]
    CWL[CloudWatch Logs]
  end

  subgraph Store["Store & analyze"]
    CWM[(CloudWatch Metrics)]
    LI[Logs Insights]
    S3L[(S3 log lake<br/>via Firehose)]
    ATH[Athena]
    AS[Application Signals<br/>SLOs]
  end

  subgraph Act
    ALM[CloudWatch Alarms<br/>composite]
    DASH[Dashboards]
    PAGE[On-call paging<br/>PagerDuty / Opsgenie]
    CHAT[Slack channel]
    ROLL[CodeDeploy / pipeline<br/>auto-rollback]
  end

  SVC --> EMF --> CWM
  SVC --> XR --> AS
  SVC --> CWL --> LI
  CF & WAF & APIGW --> CWL
  CWL --> S3L --> ATH
  DDB & OS & Q --> CWM
  RUM & SYN --> CWM
  CWM --> AS --> ALM
  CWM --> ALM
  ALM --> PAGE & CHAT & ROLL
  CWM --> DASH
```

**Why this stack.** It is native to AWS, defined in CDK, and needs no collector fleet to run. Powertools gives us structured logs, EMF metrics and tracing in a few lines per Lambda or service. OTel (ADOT) keeps traces portable if we later move to Datadog, Grafana or Honeycomb.

## 3. SLIs and SLOs

| Journey | SLI (how measured) | SLO (28-day) | Source |
|---|---|---|---|
| **Browse / PDP** | % of `/products`, `/host products` requests with 2xx/3xx/4xx (not 5xx) **and** < 150 ms server time | 99.9% | API GW/ALB logs, Application Signals |
| **Search** | % of `/search` requests successful **and** < 300 ms | 99.5% | Search API EMF |
| **Offers** | % of `/offers` requests successful **and** < 100 ms | 99.95% | Offer API EMF |
| **Page experience** | LCP p75 on mobile | < 2.5 s | CloudWatch RUM |
| **Price freshness** | feed received → price visible via `/offers`, p95 | < 5 min | price canary |
| **Stock freshness** | feed received → stock visible, p95 | < 2 min | stock canary |
| **Content/compatibility freshness** | feed received → searchable, p95 | < 15 min | compatibility canary |
| **Price integrity** | % of checkouts where the quote matched the charged price | 99.99% | OMS quote-validation events |
| **Compatibility integrity** | compatibility-related returns / orders | below baseline, trend | returns data (daily) |

**Error budget example:** a 99.9% PDP SLO over 28 days allows about 40 minutes of bad minutes. Its **burn rate** drives paging (see §9).

## 4. Golden signals per component

| Component | Latency | Traffic | Errors | Saturation |
|---|---|---|---|---|
| CloudFront | origin latency | requests, **cache hit ratio** | 4xx/5xx rate | origin shield miss rate |
| API GW / ALB | p50/p99 per route | RPS per route | 5xx, throttles | target connection errors |
| Catalog / Search / Offer services | p99 per endpoint | RPS | 5xx, timeouts, breaker opens | CPU, memory, task count vs. max |
| DynamoDB | `SuccessfulRequestLatency` p99 | consumed RCU/WCU | `SystemErrors`, `UserErrors` | **`ThrottledRequests`**, GSI back-pressure |
| DAX | latency | hits/misses | errors | CPU, evictions, **hit ratio** |
| OpenSearch | search & indexing latency p99 | query rate | 5xx, rejected threads | **JVM pressure**, CPU, cluster status (red/yellow) |
| DynamoDB Streams / Pipes | `IteratorAge` | records | failed invocations | iterator age trend |
| SQS (per consumer) | **ApproximateAgeOfOldestMessage** | sent/received | **DLQ ApproximateNumberOfMessagesVisible** | backlog depth |
| Lambda (writers, indexer) | duration p99 | invocations | errors, **partial batch failures** | concurrency vs. reserved, throttles |
| Step Functions (ingestion) | execution time | executions | failed / timed out | Map item failure rate |

## 5. Freshness: end-to-end canaries

Component metrics can all be green while the pipeline is still broken. For example, the indexer may be ack'ing messages it silently drops. So we measure **the promise itself**.

```mermaid
sequenceDiagram
  autonumber
  participant SC as Synthetics canary (every 1 min)
  participant L as S3 landing / stock API
  participant P as Ingestion → DDB → Streams → consumers
  participant API as Public APIs (/offers, /search)
  participant CW as CloudWatch

  SC->>L: write canary SKU CANARY-001 price = minute-of-day (t0)
  L->>P: normal pipeline (no special path)
  loop poll every 10s up to 10 min
    SC->>API: GET /offers?skus=CANARY-001 and /search?q=CANARY-001
    API-->>SC: price / doc version
  end
  SC->>CW: PutMetric FreshnessSeconds{feed=price|stock|compatibility} = t_visible − t0
  CW-->>CW: alarm if p95 > SLO for 3 of 5 datapoints
```

- One canary record per feed type (price, stock, compatibility/content) and **per region**, so we also catch Global Tables replication lag and a stale regional index.
- Canary SKUs are excluded from shopper-facing results, sitemaps and marketplace feeds by a `synthetic: true` flag.
- Synthetics also runs **journey canaries**: select a host product, search "replacement filters", open a PDP, check "fits", and fetch offers. They run every minute from two regions.

## 6. Data-quality monitoring

```mermaid
flowchart LR
  F[Supplier file] --> V{Validate}
  V -->|ok| D[Diff]
  V -->|invalid rows| QR[(Quarantine)]
  D --> BR{Blast-radius<br/>breaker}
  BR -->|within limits| W[Apply]
  BR -->|">20% deletes or >5% invalid"| H[Halt file]
  QR --> M1[metric: QuarantineRate by supplier]
  H --> M2[metric: BreakerTrips by supplier]
  W --> M3[metric: RowsApplied / Added / Deleted]
  M1 & M2 & M3 --> SC[Supplier data-quality scorecard]
  RET[Returns: reason = wrong fit] --> SC
  SC --> ALM[Alarm + weekly review with data team]
```

| Metric | Why | Alert |
|---|---|---|
| `QuarantineRate{supplier}` | feed got worse | > 2× 7-day baseline → Slack |
| `BreakerTrips{supplier}` | truncated / bad file blocked | any → Slack + data-team ticket |
| `CompatibilityDeletes{supplier}` | silent compatibility loss | > 5% of supplier's rows in 24 h → page |
| `ConditionalCheckFailed{reason=stale}` | replays / clock skew | spike vs. baseline → Slack |
| `PriceDelta{pct}` distribution | fat-finger prices ($349 → $3.49) | any SKU drops > 70% → hold + review |
| `OrphanCompatibility` | compatibility rows pointing to an unknown `hostProductId` | > 0.1% of a file → quarantine |
| `IndexDrift` | nightly sample: DDB vs. OpenSearch `version` mismatch | > 0.01% → ticket + targeted reindex |
| Wrong-fit return rate | the business truth | weekly trend by brand/supplier |

## 7. Distributed tracing

```mermaid
flowchart LR
  B[Browser<br/>RUM traceparent] --> CF[CloudFront] --> GW[API GW]
  GW --> S[Search API]
  S --> OS[(OpenSearch)]
  S --> O[Offer API batch hydrate]
  O --> DDB[(Offers)]
  subgraph Async["Async: trace context carried in event metadata"]
    ST[Stream record] --> P[Pipes enrich] --> EB{{EventBridge}} --> Q[[SQS]] --> IX[Indexer] --> OS
  end
```

- W3C `traceparent` is propagated from the browser (RUM) through CloudFront and API Gateway into the services. Services use the ADOT / X-Ray SDK.
- **Async correlation.** The writer stamps `correlationId = feedFileId:rowId`. Pipes enrichment copies it into the event envelope, and consumers log it. One query answers "why is SKU X stale?" across the whole pipeline.
- Sampling: 5% of normal traffic, **100% of errors and slow requests** (tail-based on p99 breach), 100% of canaries.

## 8. Structured logging

Every log line is JSON, from Powertools Logger:

```json
{"ts":"2026-12-10T20:01:02Z","level":"INFO","service":"offer-api","region":"us-west-2",
 "traceId":"1-6758…","correlationId":"feed-8812:row-1203","route":"GET /v1/offers",
 "sku":"S1","hostProductId":"V9001","status":200,"latencyMs":18,"cache":"DAX_HIT","version":42}
```

- **No PII** in logs. Shopper IDs are hashed, and there are no addresses or emails. ZIP is truncated to 3 digits.
- Retention: 30 days hot in CloudWatch Logs. Firehose archives to S3 (Parquet), queryable in Athena for 13 months.
- Saved Logs Insights queries come with each runbook (e.g. "top 20 slowest routes in the last 15 min by p99").

## 9. Alerting & error budgets

Use **multi-window, multi-burn-rate** alerts on SLOs. Page only when the budget is burning fast and the burn is still happening.

```mermaid
flowchart TB
  SLO[SLO: PDP 99.9% / 28d] --> F{Burn rate}
  F -->|"14.4× over 1h AND 5m"| P1[SEV-2 page<br/>budget gone in ~2 days]
  F -->|"6× over 6h AND 30m"| P2[Page, business hours]
  F -->|"1× over 3d"| T[Ticket]
```

| Severity | Examples | Route |
|---|---|---|
| **Page (SEV-1/2)** | SLO fast burn on Browse/Search/Offers; stock freshness p95 > 2× SLO; DLQ depth > 0 for 15 min on the **offers** consumer; compatibility-delete anomaly; region health check failing | On-call phone |
| **Urgent (business hours)** | Slow burn; OpenSearch JVM > 85%; DDB throttles > 0 sustained; edge hit ratio < 75% | Slack + ticket |
| **Ticket** | Quarantine rate up; index drift; cost anomaly | Backlog |

- **Composite alarms** cut noise. For example, page on "Search SLO burn" only, and attach the contributing OpenSearch JVM and latency alarms as context rather than paging on each.
- **DLQ alarms fire on depth > 0 and on age.** Every DLQ has a documented **redrive** procedure (SQS redrive to source after fix).
- Every alarm description links its runbook URL.

## 10. Dashboards

| Dashboard | Audience | Top row |
|---|---|---|
| **Catalog health (exec)** | Eng leads, on-call | SLO status + budget remaining per journey, freshness p95 per feed, edge hit ratio |
| **Read path** | On-call | p99 by route, 5xx by route, DAX hit ratio, OpenSearch latency/JVM, DDB throttles |
| **Ingestion pipeline** | Data + platform | files received/applied/halted, rows/s, queue age & DLQ depth per consumer, stream iterator age |
| **Data quality** | Data team, merch | supplier scorecard, quarantine rate, breaker trips, price-delta outliers, wrong-fit returns |
| **Peak sale event** | War room | RPS vs. forecast, capacity headroom (DDB, OS, ECS tasks), WAF blocks, cost/hour |

## 11. Incident response & runbooks

```mermaid
flowchart LR
  A[Alarm] --> T[Triage<br/>customer impact? which journey?]
  T --> M[Mitigate first<br/>rollback · fail over · breaker · scale]
  M --> C[Communicate<br/>status channel every 30 min]
  C --> R[Root cause<br/>traces + correlationId]
  R --> PM[Blameless postmortem<br/>action items with owners & dates]
  PM --> G[New alarm / test / guardrail]
```

**Runbooks (one per paging alarm), for example:**
- **Search SLO burn:** check OpenSearch health → if red/yellow or JVM > 90%, flip the `search.fallback` flag (DDB GSI browse) → scale replicas → investigate slow logs.
- **Stock freshness breach:** check per-stage canary timings (landing → writer → stream → offers) → find the stalled stage via queue age / iterator age → redrive the DLQ after fixing.
- **Compatibility-delete anomaly:** halt the supplier's pipeline → restore from the last good snapshot (S3 versioned raw + replay) → open a supplier ticket.
- **Region unhealthy:** confirm via Route 53 health + synthetics → fail over reads → redeploy ingestion in the secondary region via CDK.

## 12. Deploy safety: alarm-gated rollout

```mermaid
flowchart LR
  PR[PR + tests ≥ 90% coverage] --> B[Build + CDK synth]
  B --> STG[Staging<br/>integration + load test]
  STG --> C1[Prod us-west-2: 10% canary]
  C1 -->|bake 30 min, alarms green| C2[us-west-2: 100%]
  C2 -->|bake 1 h| E1[us-east-1: 100%]
  C1 -.alarm.-> RB[Auto-rollback]
  C2 -.alarm.-> RB
  E1 -.alarm.-> RB
```

- Lambda: CodeDeploy linear/canary traffic shifting with alarm rollback. ECS: blue/green with CloudWatch alarm gates.
- Feature flags (AppConfig) for ranking changes, new ingestion rules and the search fallback. Each flag flip is logged as an annotation on dashboards.
- **Shadow traffic** before a search index alias flip: compare top-10 overlap and latency between `products_vN` and `vN+1`.

## 13. Capacity & cost monitoring

- **Headroom alarms:** DDB consumed vs. provisioned or on-demand table limits, ECS tasks vs. max, OpenSearch CPU/JVM vs. 70% planning threshold, Lambda concurrency vs. reserved.
- **Load test before peak:** replay real query logs at 5× in staging 4 weeks before peak sale, and pre-scale OpenSearch replicas and ECS minimums.
- **Cost per 1k requests** per service and **cost per feed file**, with AWS Cost Anomaly Detection on catalog accounts.
- **Edge hit ratio** is also a cost SLI. Every 1% drop at peak means about 40 more origin req/s.

## 14. Implementation in CDK

- One `ObservabilityConstruct` per service. It creates standard alarms (p99, 5xx, throttles), SLOs (Application Signals), a dashboard section and runbook links **from the service definition**, so a new service can't ship without them.
- One `QueueWithDlq` construct for every SQS consumer. It always creates the DLQ, the depth and age alarms, and the redrive policy.
- Canaries, RUM app monitor and Firehose log archive live in a shared `PlatformObservabilityStack` per region.
- Alarm thresholds live in config per environment and are reviewed in the postmortem process.

⬅ Back to [README](../README.md)
