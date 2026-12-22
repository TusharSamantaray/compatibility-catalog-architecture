# 01 · Blueprint: Compatibility Catalog Architecture

> One-page architecture overview. Read this first; the [spec](02-spec.md) says *what* and *how well*, the [design doc](03-design-doc.md) says *how*.

## The problem in one sentence

Serve a huge, compatibility-driven product catalog to a read-heavy shopper audience **fast and correctly**, while hundreds of supplier feeds keep changing products, prices and stock underneath it.

## What makes a large, compatibility-driven catalog different

| Simple catalog | Large catalog with compatibility |
|---|---|
| "Show me blue shirts" | "Show me replacement filters **that fit my specific appliance model**" |
| Product × attributes | Product × attributes × **compatibility** (one SKU fits hundreds of host products / devices / models) |
| Few suppliers, curated | Many suppliers/brands pushing bulk product, compatibility, price and stock feeds (XML/CSV/API) |
| Wrong data = mild annoyance | Wrong compatibility = **return, refund, lost trust** (and cost on the order side) |

Compatibility is the core of the domain. Every design choice below starts from it.

## Guiding principles

1. **Size it before building it.** Reads outnumber writes by roughly 1000:1. Make the read path wide and cached, and keep the write path narrow and correct.
2. **One write, derived events.** Ingestion writes the record once. Every downstream view (search index, caches, marketing feeds, analytics) comes from the **change stream (CDC)**. We never dual-write.
3. **Split by volatility.** Product content and compatibility change daily, prices hourly, stock by the minute. Store, cache and invalidate each on its own clock.
4. **Every consumer is idempotent.** Delivery is at least once. Updates carry versions, so a duplicate or out-of-order event is dropped and never applied twice.
5. **Fail soft on reads, fail loud on data.** If search degrades, fall back to compatibility browse. Bad supplier rows go to quarantine and a DLQ with alarms on depth, and never reach the live site.
6. **Use managed AWS primitives we already know how to operate.** DynamoDB + Streams, EventBridge (Pipes), SQS, Lambda, Step Functions, OpenSearch, CloudFront, all defined in CDK.

## The architecture on one slide

```mermaid
flowchart LR
  subgraph Shoppers
    U[Browser / App]
  end
  subgraph Edge
    CF[CloudFront + WAF<br/>cached pages & static compatibility hierarchy data]
  end
  subgraph Read["Read path (wide, cached, eventually consistent)"]
    APIGW[API Gateway / ALB]
    CAT[Catalog API]
    SRCH[Search API]
    OFR[Offer API<br/>price + availability]
    DAX[(DAX)]
    OS[(OpenSearch<br/>products × compatibility)]
  end
  subgraph SoT["Source of truth"]
    DDB[(DynamoDB<br/>Catalog + Compatibility)]
    OFFERS[(DynamoDB<br/>Offers: price/stock)]
  end
  subgraph Ingest["Write path (narrow, validated, idempotent)"]
    FEEDS[Supplier feeds<br/>XML / CSV / API]
    S3[(S3 landing<br/>raw + versioned)]
    SF[Step Functions<br/>parse · validate · diff]
    Q[[SQS + DLQ]]
  end
  subgraph Events["Change data capture"]
    STR[DynamoDB Streams]
    PIPE[EventBridge Pipes<br/>+ enrich Lambda]
    EB{{EventBridge bus}}
  end

  U --> CF --> APIGW
  APIGW --> CAT --> DAX --> DDB
  APIGW --> SRCH --> OS
  APIGW --> OFR --> OFFERS
  FEEDS --> S3 --> SF --> Q --> DDB
  Q --> OFFERS
  DDB --> STR --> PIPE --> EB
  OFFERS --> STR
  EB --> IDX[Search indexer] --> OS
  EB --> INV[Cache invalidator] --> CF
  EB --> MKT[Marketplace / Google Shopping feeds]
  EB --> ANA[Firehose → S3 → Athena]
  EB --> OMS[Order system<br/>price/compatibility snapshot]
```

## Four bounded contexts

| Context | Owns | Changes | Store | Freshness target |
|---|---|---|---|---|
| **Host product (compatibility hierarchy)** | Category/Brand/Model/Variant tree | Monthly | S3 JSON on CloudFront + DynamoDB | Hours is fine |
| **Product & Compatibility** | Products, SKUs, attributes, images, compatibility applications | Daily feed drops | DynamoDB (SoT) → OpenSearch | < 15 min |
| **Offer** | Price, promo, stock per distribution center, ETA | Minutes | DynamoDB `Offers` (separate table) | Price < 5 min, stock < 2 min |
| **Search & Browse** | Denormalized index, facets, ranking | Derived | OpenSearch | Lags SoT by seconds |

## Rollout in one line

Use the phased rollout pattern. Put a facade in front, mirror the existing catalog through CDC, move **read** traffic first (compatibility hierarchy selector, then PDP, then search), and move ingestion last. Keep rollback live the whole time.

➡ Next: [02 · Spec](02-spec.md)
