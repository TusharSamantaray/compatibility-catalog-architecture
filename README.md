# Compatibility Catalog Architecture

**A reference architecture for a large-scale, read-optimized, event-driven product catalog with compatibility rules, on AWS.**

> Reference design, not a shipped production system. Every number here is a labelled assumption, chosen to be the right order of magnitude. This repository is a system-design exercise: blueprint, spec, design doc, and observability plan.

## The problem

Many catalogs sell products that only work with something the shopper already owns: a filter that must fit their appliance, a case that must fit their phone, a charger that must match their device. One SKU can be compatible with hundreds of host products, so the catalog is **product × compatible host product**, not just products. Wrong compatibility data means returns, refunds, and lost trust, so correctness of the compatibility rules is the hard part, and the design is built around it.

The system has to handle:

- Supplier data arriving as bulk files (XML/CSV) and APIs: product content, compatibility lists, price, and stock, each changing on a different clock.
- Read-heavy traffic (roughly 1000:1 read/write) where shoppers filter by "fits my device" first.
- Price and stock that must stay fresh without busting page caches on every change.

## Design highlights

- **One write, derived events.** Ingestion writes each record once to DynamoDB; every downstream view (search index, caches, feeds, analytics) is derived from DynamoDB Streams via EventBridge Pipes. No dual writes.
- **Split by volatility.** Product content and compatibility change daily, prices hourly, stock by the minute. Each is stored, cached, and invalidated separately.
- **Compatibility as data.** Compatibility rules are modeled in a DynamoDB single-table design with a category → brand → model → variant hierarchy, resolved at read time and indexed into OpenSearch for filtered search.
- **Idempotent consumers.** At-least-once delivery everywhere; versioned updates and external versioning in OpenSearch drop duplicates and out-of-order events.
- **Fail soft on reads, fail loud on data.** Search degradation falls back to compatibility browse; bad supplier rows go to quarantine and a DLQ with alarms, never to the live site.
- **Managed AWS primitives.** CloudFront + WAF, API Gateway/ALB, ECS Fargate + Lambda, DynamoDB (Global Tables, DAX), OpenSearch, EventBridge, SQS, S3 + Step Functions ingestion, Firehose/Athena analytics, CloudWatch/X-Ray/ADOT observability, infrastructure as AWS CDK.

## Documents

| Document | What it covers |
|---|---|
| [01 · Blueprint](docs/01-blueprint.md) | One-page architecture overview and guiding principles |
| [02 · Spec](docs/02-spec.md) | Product and technical specification: requirements, APIs, scale assumptions |
| [03 · Design doc](docs/03-design-doc.md) | High-level design: data model, ingestion, read path, failure modes, trade-offs |
| [04 · Observability](docs/04-observability.md) | SLOs, metrics, tracing, alarms, and cost signals |

## Status

Design documents only. No application code, and no claim of production deployment. The value is in the trade-off reasoning: DynamoDB vs relational for compatibility data, CDC vs dual-write, cache invalidation by volatility class, and blast-radius controls for bad supplier data.

## License

MIT. See [LICENSE](LICENSE).
