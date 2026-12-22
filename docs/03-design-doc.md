# 03 · Design Doc: Compatibility Catalog (High-Level Design)

> Implements the [spec](02-spec.md). The diagrams are Mermaid and render natively on GitHub.

## Contents
1. [Context & goals](#1-context--goals)
2. [Architecture](#2-architecture)
3. [Data model](#3-data-model)
4. [Ingestion pipeline (write path)](#4-ingestion-pipeline-write-path)
5. [Change data capture & event fan-out](#5-change-data-capture--event-fan-out)
6. [Search & faceted browse](#6-search--faceted-browse)
7. [Read path & caching](#7-read-path--caching)
8. [Price & availability (the volatile slice)](#8-price--availability-the-volatile-slice)
9. [Multi-region](#9-multi-region)
10. [Failure modes: break it before they do](#10-failure-modes-break-it-before-they-do)
11. [Observability & SLOs](#11-observability--slos)
12. [Migration plan (phased rollout)](#12-migration-plan-phased rollout)
13. [Alternatives considered](#13-alternatives-considered)
14. [Risks & open questions](#14-risks--open-questions)

---

## 1. Context & goals

**Assumed current state.** A monolithic catalog on a relational database. Search runs on a separate engine fed by nightly batch. Price and stock are cached together with page content, so each stock change either busts the page cache or shows stale data.

**Goals.** (1) p99 ≤ 150 ms catalog / ≤ 300 ms search at 5× peak. (2) Price < 5 min and stock < 2 min freshness. (3) A bad supplier feed can never corrupt live compatibility. (4) Survive a region loss.

**Non-goals.** Re-platforming checkout or OMS, a recommendations engine, and a merchandising UI. The design only defines interfaces to these.

## 2. Architecture

```mermaid
flowchart TB
  subgraph Edge
    R53[Route 53<br/>latency routing + health checks]
    CF[CloudFront + WAF + Bot Control]
    S3S[(S3: static compatibility hierarchy tree<br/>+ SSR assets)]
  end

  subgraph Region["Each region (us-west-2 primary, us-east-1 secondary)"]
    APIGW[API Gateway / ALB]
    subgraph Services
      CAT[Catalog API<br/>ECS Fargate]
      SRCH[Search API<br/>ECS Fargate]
      OFR[Offer API<br/>Lambda/Fargate]
    end
    DAX[(DAX cluster)]
    DDB[(DynamoDB Global Table<br/>Catalog)]
    OFF[(DynamoDB Global Table<br/>Offers)]
    OS[(OpenSearch domain<br/>alias → products_vN)]
    STR[DDB Streams] --> PIPE[EventBridge Pipes<br/>filter + enrich Lambda] --> BUS{{EventBridge bus}}
    BUS --> SQSI[[SQS: index]] --> IDX[Indexer Lambda<br/>bulk, idempotent] --> OS
    BUS --> SQSC[[SQS: cache]] --> INV[Invalidator Lambda] --> CF
    BUS --> SQSM[[SQS: marketplaces]] --> MKT[Google Shopping / eBay / Amazon feeds]
    BUS --> FH[Firehose → S3 → Athena/Redshift]
    BUS --> OMSB[OMS event bus<br/>cross-account]
  end

  subgraph Ingest["Ingestion (home region only)"]
    SUP[Suppliers: SFTP / S3 / API / EDI]
    LND[(S3 landing<br/>versioned, Object Lock)]
    SFN[Step Functions<br/>Distributed Map]
    WQ[[SQS write queue<br/>+ DLQ]]
    WR[Writer Lambda<br/>conditional writes]
    QUAR[(S3 quarantine<br/>+ review UI)]
  end

  Client((Shopper)) --> R53 --> CF
  CF --> S3S
  CF --> APIGW
  APIGW --> CAT --> DAX --> DDB
  APIGW --> SRCH --> OS
  APIGW --> OFR --> OFF
  SUP --> LND --> SFN --> WQ --> WR
  WR --> DDB
  WR --> OFF
  SFN -. invalid rows .-> QUAR
  DDB --> STR
  OFF --> STR
```

**Why these pieces**
- **DynamoDB** is the source of truth. All access patterns are key lookups (product by id, compatibility by host product+category, offer by sku). It scales flat, Global Tables give us multi-region for free, and Streams give us CDC for free.
- **OpenSearch** handles everything DynamoDB is bad at: free text, typo tolerance, facets, aggregations and ranking. It is a **derived** view that we can always rebuild from DynamoDB.
- **EventBridge Pipes + SQS** move CDC events from the stream to consumers. They handle filtering, enrichment, buffering, retries and DLQs without our own consumer fleet.
- **Step Functions Distributed Map** splits a multi-GB supplier file into chunks processed in parallel, with per-item retry and a failure threshold.
- **ECS Fargate for hot read APIs** because steady high RPS is cheaper than Lambda and avoids cold starts on p99. Lambda handles the bursty, event-driven work.
- **CDK** for everything, one stack per bounded context, and a pipeline that deploys region by region.

## 3. Data model

### 3.1 Catalog table (DynamoDB, single-table)

| Entity | PK | SK | Notes |
|---|---|---|---|
| Product | `P#{productId}` | `META` | title, brand, category, attributes, images, `version`, `contentHash` |
| SKU | `P#{productId}` | `SKU#{sku}` | variant attrs (position, finish), UPC, MPN |
| Compatibility (by product) | `P#{productId}` | `FIT#{hostProductId}` | notes, qualifiers, `source` (supplier/override) |
| Interchange | `PN#{normalizedPartNumber}` | `P#{productId}` | OEM and competitor numbers → product |
| Host product | `V#{hostProductId}` | `META` | category, brand, model, variant |
| Override | `P#{productId}` | `OVR#{field}` | merchandiser/data-team edit; wins over feed |
| Feed ledger | `FEED#{supplierId}` | `FILE#{sha256}` | idempotency + status + counts |

**GSI1 (compatibility by host product).** `GSI1PK = V#{hostProductId}#C#{categoryId}`, `GSI1SK = {popularityBucket}#{productId}`
→ "Replacement filters for host product V, most popular first" is **one Query**. This is the fallback browse path when search is degraded, and it backs "does it fit?" checks.

**Hot partition check.** One host product × category has at most a few thousand rows, so it is fine. A *universal* part that fits 20k host products writes 20k GSI rows once per change. That is acceptable because content changes are rare, and the writer throttles itself via SQS.

**"Does product P fit host product V?"** `GetItem(P#P, FIT#V)` is O(1). Shoppers ask this on every PDP.

### 3.2 Offers table (separate on purpose)

| PK | SK | Attributes |
|---|---|---|
| `SKU#{sku}` | `PRICE` | listPrice, salePrice, promoId, currency, `effectiveAt`, `version` |
| `SKU#{sku}` | `STOCK#{locationId}` | qty, `asOf`, leadTimeDays |
| `SKU#{sku}` | `ATP` | rolled-up available-to-promise across DCs, written by stream aggregator |

It is separate because Offers takes roughly 100× the write rate of Catalog. That means different capacity, different stream consumers and a different cache TTL. A stock storm should never compete with content reads.

### 3.3 Search document (OpenSearch)

```json
{
  "productId": "P123", "title": "HEPA Replacement Filter", "brand": "Acme Home",
  "category": ["appliance-parts", "filters"], "attrs": {"size": "standard", "material": "HEPA"},
  "partNumbers": ["D1089", "45022-TR0-A01"],
  "compatibility": ["V9001", "V9002", "..."],
  "compatibilityYMM": ["2014|acme|appliance model", "..."],
  "price": 34.99, "inStock": true, "popularity": 0.87,
  "version": 42
}
```
- `compatibility` is a keyword array, so "fits my host product" is a **filter**, not a score. It is cached by OpenSearch and cheap.
- Universal parts (fits > 5k host products) get `universal: true` instead of a huge array, and the query uses `compatibility:V OR universal:true`.
- `price`/`inStock` in the index are **approximate**, used only for sort and facets. The PDP and cart read Offers.

## 4. Ingestion pipeline (write path)

```mermaid
sequenceDiagram
  autonumber
  participant S as Supplier
  participant L as S3 Landing
  participant SF as Step Functions
  participant LG as Feed Ledger (DDB)
  participant Q as SQS write queue
  participant W as Writer Lambda
  participant DB as DynamoDB (Catalog/Offers)
  participant QR as Quarantine + DLQ

  S->>L: upload compatibility_2026-12-10.xml
  L->>SF: S3 event (via EventBridge)
  SF->>LG: PutItem FEED#sup/FILE#sha256 (attribute_not_exists)
  alt already seen
    LG-->>SF: ConditionalCheckFailed → stop (duplicate file = no-op)
  end
  SF->>SF: Distributed Map: parse chunk → validate → normalize
  SF->>SF: diff vs. last applied snapshot (contentHash)
  SF-->>QR: invalid rows (unknown hostProductId, bad price, schema)
  SF->>SF: circuit breaker: >X% invalid or >Y% deletes → halt file, page data team
  SF->>Q: changed records only (batch)
  Q->>W: batches of 25
  W->>DB: TransactWrite/PutItem with condition version < :new
  alt stale or duplicate
    DB-->>W: ConditionalCheckFailed → ack + count (idempotent drop)
  end
  W-->>QR: after N retries → DLQ (alarm on depth)
  SF->>LG: mark file APPLIED with counts
```

**Key decisions**
1. **Idempotent at two levels.** File level: `sha256` in the ledger. Record level: conditional write on `version`/`asOf`. A replayed file or a redelivered SQS message changes nothing.
2. **Diff before write.** A daily full supplier file may have 5M rows but only 50k real changes. Writing only the delta cuts DynamoDB cost and stream volume by ~100×, so downstream consumers see only real changes.
3. **Circuit breaker on blast radius.** If a supplier file would delete more than 20% of their compatibility, or more than 5% of rows are invalid, we halt that file and don't apply it. This is the guardrail behind "0 compatibility regressions" (N5). The most common real-world bad feed is a truncated file, and to a naive diff that looks like mass deletion.
4. **Overrides win.** The writer skips any field that has an `OVR#` record. Data-team fixes are never overwritten by the next feed.
5. **Backpressure.** The SQS queue plus reserved concurrency on the writer cap DynamoDB write rate. A 3k/s burst drains in minutes instead of throttling the table that shoppers read.
6. **Stock fast lane.** High-frequency stock APIs and EDI 846 skip Step Functions and go straight to an SQS FIFO queue (grouped by SKU) and then the writer. That keeps p95 stock latency under 2 min.

## 5. Change data capture & event fan-out

```mermaid
flowchart LR
  subgraph Bug["❌ Dual write (what we avoid)"]
    A1[Writer] --> B1[(DB)]
    A1 --> C1{{Bus}}
    X1[crash between = index never updated]:::bad
  end
  subgraph Fix["✅ One write + CDC"]
    A2[Writer] --> B2[(DynamoDB)] --> S2[Streams] --> P2[EventBridge Pipes<br/>filter + enrich] --> C2{{EventBridge}}
  end
  classDef bad fill:#fdd,stroke:#c00
```

- **Writers never publish events.** Events come from DynamoDB Streams (CDC). This removes the dual-write race. It is the same guarantee as a transactional outbox, without the outbox table.
- **Pipes enrichment** turns a raw `NEW_AND_OLD_IMAGES` record into a domain event:
  `catalog.product.updated`, `catalog.compatibility.changed`, `offer.price.changed`, `offer.stock.changed`. Each has `{entityId, version, changedFields, occurredAt, eventId}`.
- **Each consumer has its own SQS queue + DLQ.** A slow marketplace feed can't hold back the search indexer. Each queue alarms on **DLQ depth > 0** and **age of oldest message**, not only on whether messages exist.
- **Consumers are idempotent.** The indexer uses OpenSearch `external` versioning (`version_type=external`), so the engine itself rejects an older version. Others dedupe on `eventId` with Powertools Idempotency backed by DynamoDB (TTL 24 h).
- **Ordering.** Streams are ordered per item. We don't need global order. Per-entity `version` comparison handles everything else.

## 6. Search & faceted browse

```mermaid
flowchart LR
  Q[GET /search?q=pads&hostProductId=V9001&brand=X] --> QS[Search API]
  QS --> QU[Query understanding<br/>synonyms · part-number detect · spell]
  QU -->|part number| PN[(DDB PN# lookup)]
  QU -->|text| OSQ[OpenSearch bool query]
  OSQ --> F[filter: compatibility=V9001 OR universal<br/>filter: brand=X]
  OSQ --> M[must: multi_match title^3, attrs, brand]
  OSQ --> AG[aggs: brand, position, price band, inStock]
  OSQ --> RK[function_score: popularity, margin, in-stock boost]
  RK --> RES[results + facets]
  RES --> HYD[hydrate live price for top N via Offers]
```

- **Index lifecycle.** Use blue/green indices behind an alias (`products` → `products_v17`). A full reindex builds `v18` from a DynamoDB export to S3 while the incremental stream keeps feeding both. Then flip the alias. We never reindex in place.
- **Sizing (assumption).** ~1M docs × ~10 KB with compatibility arrays ≈ 10 GB primary. 3 data nodes × 2 AZs plus replicas is plenty. We scale replicas for read QPS, not shards.
- **Compatibility as filter context** means it is cached as a bitset per `hostProductId`, so repeated searches for popular host products are very cheap.
- **Degraded mode.** If OpenSearch is unhealthy (breaker on p99/errors), category browse falls back to **DDB GSI1** (host product+category → products). Free text shows "showing top parts for your host product". Shoppers can still buy.
- **Hydrate the top N.** The search response carries indexed (approximate) price, and the Search API hydrates live price/stock for the top ~24 results in one batched `BatchGetItem` on Offers. That costs ~5 ms.

## 7. Read path & caching

Cache layers, from closest to the shopper:

| Layer | What | TTL / invalidation |
|---|---|---|
| **Browser** | static assets, compatibility hierarchy JSON | immutable, content-hashed URLs |
| **CloudFront** | compatibility hierarchy tree (tiny, ~2 MB total) | 24 h + versioned path `/ymm/v{n}/…` |
| **CloudFront** | PDP & category HTML **shell** (no price/stock) | 10 min + `stale-while-revalidate` |
| **CloudFront** | `/v1/products/{id}` content JSON | 10 min, ETag/304 |
| **CloudFront** | `/v1/search` responses (normalized query key) | 60 s (smooths peak sale spikes on head queries) |
| **CloudFront** | `/v1/offers` | **not cached** or 15–30 s max |
| **DAX** | Catalog `GetItem`/`Query` | write-through, item cache ~5 min |
| **OpenSearch** | filter/request cache | automatic |

- **Split page = cacheable shell + live island.** The shell (content, compatibility, images, SEO markup) is cached at the edge for minutes. Price/stock/ETA is a small client or edge-side fetch to `/offers`. That gets us ~85%+ edge hit ratio **and** 2-minute stock freshness. They stop fighting each other.
- **Invalidation.** We prefer **versioned URLs** and short TTLs over CloudFront invalidations, which are slow and cost money at volume. The cache-invalidator consumer only issues path invalidations for content changes on top-traffic products.
- **Request coalescing.** CloudFront Origin Shield collapses concurrent misses for the same key into one origin request. That prevents a thundering herd when a hot PDP expires.
- **SEO.** Server-rendered shell, canonical host product-category URLs (`/filters/model-x`), and sitemaps regenerated from the stream.

## 8. Price & availability (the volatile slice)

```mermaid
sequenceDiagram
  participant B as Browser
  participant CF as CloudFront
  participant O as Offer API
  participant OF as Offers table
  participant OMS as Order system
  B->>CF: GET /filters/.../P123 (shell, cached)
  B->>O: GET /v1/offers?skus=S1&zip=90802
  O->>OF: BatchGet SKU#S1 PRICE, ATP
  O-->>B: {price:34.99, qty:"in stock", eta:"Fri", quoteId: sig(S1,34.99,exp=15m)}
  B->>OMS: add to cart / checkout with quoteId
  OMS->>O: validate quoteId (sig + current price)
  alt price changed or expired
    O-->>OMS: new quote → shopper sees change BEFORE auth
  else valid
    OMS->>OMS: authorize → allocate (OMS owns inventory truth)
  end
```

- **The catalog shows availability. The OMS allocates.** The catalog's ATP is eventually consistent (seconds). The strong inventory decrement happens in the order system at allocation. Overselling is handled by OMS backorder or cancel flows, and we measure it.
- **The signed quote** keeps "price shown = price charged" without a synchronous dependency at browse time.
- **ETA by ZIP.** Nearest DC with stock + carrier transit table (static, edge-cached) → "Arrives Fri".

## 9. Multi-region

```mermaid
flowchart LR
  U((Shoppers)) --> R53{Route 53<br/>latency + health}
  R53 --> W[us-west-2<br/>Read APIs · DAX · OpenSearch]
  R53 --> E[us-east-1<br/>Read APIs · DAX · OpenSearch]
  W <-->|DynamoDB Global Tables<br/>~1s replication| E
  ING[Ingestion<br/>home: us-west-2] --> W
  W -. failover: CDK redeploys ingestion .-> E
```

- **Reads are active-active.** Each region has its own read APIs, DAX and **its own OpenSearch** domain fed by its **local** stream of the replicated table. No cross-region calls are on the request path.
- **Writes are single-homed (ingestion runs in one region).** Catalog writes come from our own pipeline, not from shoppers, so there are no multi-writer conflicts and last-writer-wins never surprises us. If the home region is lost, ingestion fails over by deploying the same CDK stack to the other region. Feeds just queue in S3 (cross-region replication) for those minutes.
- **RPO/RTO.** RPO ≈ Global Tables replication lag (~1 s). RTO is the Route 53 health-check failover (~1–2 min) for reads.

## 10. Failure modes: break it before they do

| Failure | Impact | Mitigation |
|---|---|---|
| Supplier sends truncated/garbage file | Mass compatibility deletion | Ledger + validation + **blast-radius circuit breaker**. Keep the previous snapshot. Replay from S3 versioned raw. |
| Same file or message delivered twice | Double writes | `sha256` ledger + conditional `version` writes + idempotent consumers |
| Out-of-order updates (old price after new) | Wrong price | `effectiveAt`/`asOf` monotonic condition, so stale updates are dropped |
| Feed burst 3k/s | Read latency spikes | SQS buffer, writer reserved concurrency, separate Offers table, on-demand or pre-warmed capacity |
| OpenSearch degraded | Search down | Breaker → DDB GSI browse fallback, cached head queries at the edge |
| Indexer poison message | Index stale for some products | DLQ alarm on depth + **freshness probe** (canary SKU updated every minute, measure lag end-to-end) |
| Hot product (viral / peak sale) | Hot key | CloudFront + Origin Shield + DAX. Offers read is a single small item. |
| Scrapers hammer price endpoints | Cost / load | WAF rate rules, Bot Control, `/offers` requires a session token |
| Region loss | Partial outage | Route 53 failover, Global Tables, S3 CRR for raw feeds |
| Full reindex needed | Long rebuild | DDB export → S3 → bulk load into new index, then alias flip. Zero downtime. |
| **10× growth** | | DynamoDB scales flat. Add OpenSearch replicas. Edge absorbs most of it. The first real bottleneck is likely the **compatibility fan-out in the search index**, so we move to the `universal`/host product-group trick or a parent-child model. |

## 11. Observability & SLOs

> Full monitoring & observability spec: [04 · Observability](04-observability.md).

- **Customer-facing SLIs** at the API boundary: availability and p99 latency per endpoint (catalog, search, offers), plus edge hit ratio.
- **Freshness SLI:** `visibleAt − feedReceivedAt`, measured with synthetic canary records per feed type. It is alarmed on p95.
- **Pipeline health:** queue age of oldest message, DLQ depth, quarantine rate per supplier, circuit-breaker trips, and conditional-check-failed counts (a spike means replays or clock problems).
- **Business guardrail:** compatibility-related return rate by supplier/brand, fed back as a supplier data-quality score.
- **Tooling:** CloudWatch metrics + alarms, X-Ray/OTel traces through API → DAX/OpenSearch, Powertools structured logs, and one dashboard per bounded context.
- **Ship safely:** CDK pipeline, one region at a time with a bake period, alarm-based automatic rollback, feature flags for new ranking or ingestion rules, and shadow traffic before the alias flip.

## 12. Migration plan (phased rollout)

```mermaid
flowchart LR
  P0[Phase 0<br/>Facade + CDC mirror<br/>existing DB → DMS → new DDB] --> P1[Phase 1<br/>compatibility hierarchy selector + host product pages<br/>served from new stack]
  P1 --> P2[Phase 2<br/>PDP content + Offers API<br/>shadow-compare, then flip]
  P2 --> P3[Phase 3<br/>Search on OpenSearch<br/>A/B on conversion]
  P3 --> P4[Phase 4<br/>Ingestion moves to new pipeline<br/>existing becomes read-only]
  P4 --> P5[Phase 5<br/>Decommission existing]
```

- **Reads move first** because they are lowest risk and reversible by a routing flag. Writes (ingestion) move last.
- **Reconciliation job** runs during dual-run: nightly diff of existing vs. new by `contentHash`, and alarm on divergence.
- **Rollback stays live** until existing is cold for one full peak cycle.

## 13. Alternatives considered

| Option | Why not (here) |
|---|---|
| Relational DB (Aurora) as SoT | Compatibility joins are natural in SQL, and Aurora is a fine choice for a smaller catalog. We chose DynamoDB for flat scaling under feed bursts, built-in CDC (Streams), and Global Tables. Revisit if ad-hoc relational queries dominate. |
| Kafka + Debezium for CDC | More control and replay, but more to operate. DynamoDB Streams + EventBridge Pipes give us CDC with no brokers to run, at this volume. |
| Kubernetes for services | ECS Fargate + Lambda cover the need with less platform overhead for a small platform team. |
| Search SaaS (Algolia/Constructor) | A strong option for speed to market and merchandising tooling. The trade-off is cost at 1M docs × compatibility arrays and less control over compatibility filtering. Keep the indexer interface pluggable either way. |
| Graph DB for compatibility | Elegant for interchange/supersession chains, but the dominant query is a simple host product×category lookup that key-value + search handle fine. |
| Cache price in the page | Simple, but couples a 2-minute freshness need to a 10-minute cache. That is exactly the bug we are designing out. |

