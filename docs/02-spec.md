# 02 · Product & Technical Spec: Compatibility Catalog

| | |
|---|---|
| **Status** | Draft for discussion |
| **Scope** | Catalog: host product selector, product/compatibility data, search & browse, price/availability read path, supplier ingestion |
| **Out of scope** | Cart, checkout, payments and order management. We define only the **contract** the catalog hands to them. |

> **Assumptions.** Every number below is a clearly labelled assumption, picked to be in the right order of magnitude. Replace them with real production numbers before committing to sizing.

---

## 1. Users and jobs to be done

| Actor | Job | What must never be wrong |
|---|---|---|
| **DIY shopper** | "Find the right part for *my* device, at a fair price, that ships fast." | Compatibility. Showing "fits your device" when it doesn't. |
| **Repeat / pro shopper** | Saved saved-device list, quick reorder, bulk | Price shown = price charged |
| **Merchandiser** | Curate categories, promos, private-label placement | Promo applies where configured |
| **Supplier / data team** | Onboard and refresh product, compatibility, price and stock feeds | Bad feed must not take down good data |
| **Order system (internal)** | Price + availability + compatibility snapshot at add-to-cart/checkout | Price/stock re-validated at checkout |

## 2. Functional requirements

**Host product selection**
- F1. Cascading Category → Brand → Model → Variant selector. Results in a canonical `hostProductId`.
- F2. "Saved Devices": store up to N host products per shopper (cookie for guests, account for signed-in users).
- F3. serial number / license-plate decode to `hostProductId` (via a third-party decoder, cached).

**Discovery**
- F4. Category browse scoped to a host product: `/filters/model-x`.
- F5. Free-text search with typo tolerance, part-number search (OEM and interchange numbers), and synonyms ("rotor" = "disc").
- F6. Faceted filtering: brand, price band, position (front/rear, left/right), material, warranty, in-stock, ships-today, and **fits my host product**.
- F7. Sorting: relevance, price, rating, best-seller.

**Product detail (PDP)**
- F8. Content: title, attributes, images, specs, Q&A/reviews summary.
- F9. Compatibility block: "✔ Fits your specific appliance model EX" or the full application list, with notes ("w/o sport package").
- F10. Live price, promo, stock and delivery ETA by shopper ZIP code (closest DC).

**Ingestion & data management**
- F11. Ingest supplier files (product and compatibility XML/CSV, e.g. ACES/PIES in compatibility-driven; CSV/XLSX price & stock) and APIs on a schedule or on push.
- F12. Validate, normalize to the canonical model, diff against the previous load, and apply only the changes.
- F13. Quarantine invalid records with reasons, and let the data team inspect and replay them.
- F14. Overrides: a merchandiser or data team edit wins over the supplier feed until it is cleared.
- F15. Publish change events for search, caches, marketplace feeds, analytics and OMS.

## 3. Non-functional requirements

| # | Requirement | Target (assumption, to validate) |
|---|---|---|
| N1 | Availability of catalog read APIs | 99.95% monthly |
| N2 | Latency, server-side p99 | PDP/catalog API ≤ 150 ms · search ≤ 300 ms · compatibility hierarchy selector ≤ 50 ms (edge) |
| N3 | Page latency | LCP p75 < 2.5 s on mobile (SEO depends on it) |
| N4 | Freshness (feed received → visible) | Price p95 < 5 min · stock p95 < 2 min · content/compatibility p95 < 15 min |
| N5 | Correctness | 0 compatibility regressions from a bad feed reaching prod. Price shown = price charged (re-validated at checkout). |
| N6 | Peak | 5× normal sustained during peak sales events, 10× burst on a viral SKU |
| N7 | Durability / recovery | RPO ≤ 1 min, RTO ≤ 15 min for a full region loss |
| N8 | Ingestion throughput | Full re-load of the whole catalog in < 2 h, without hurting read latency |
| N9 | Cost | Read path mostly served from the edge. Target ≥ 85% CDN hit ratio on pages and static data. |
| N10 | Security | WAF, bot management (scrapers hit price pages hard), least-privilege IAM, supplier creds in Secrets Manager |

## 4. Back-of-envelope capacity (say it out loud)

**Catalog size (assumption)**
- ~1M sellable SKUs, ~150k of them private label.
- Host product configurations (category/brand/model/variant): ~150k.
- Average compatibility applications per SKU: ~40, so **~40M compatibility rows**. Some universal parts fit thousands of host products, and many fit one.
- Product doc (content + attributes) ~5 KB → ~5 GB. Compatibility rows ~200 B → ~8 GB. The whole catalog is **small** in storage terms. It is hard because of the **fan-out**, not the bytes.

**Read traffic (assumption)**
- ~20M visits/month, ~8 page views/visit → ~160M page views/month ≈ **60 views/s average**.
- Peak hour ×4 → ~250/s. Sale-event peak ×5 → **~1,250 page views/s**.
- Each view fans out to ~3 API calls (catalog, offer, search/recs) → **~4k API req/s at peak**, mostly cacheable.
- With an 85% edge hit ratio, the origin sees **~600 req/s at peak**. That is easy for DynamoDB + DAX and a modest OpenSearch cluster.

**Write traffic (assumption)**
- Stock: 1M SKUs × ~10 updates/day across DCs and drop-ship suppliers = 10M/day ≈ **115 writes/s average**, bursting to **~3k/s** when a large supplier drops a file.
- Price: ~1M/day repricing ≈ 12/s average, also bursty.
- Content/compatibility: ~1–5% of SKUs change per day → 10–50k products, ~2M compatibility rows/day.

**What this tells us**
- Reads are ~1000× the *business* writes, but feed writes are **bursty**. We need to **buffer** them (SQS) so a supplier drop can't starve reads.
- Price and stock churn ~100× faster than content. So they **must not** sit in the same cached object as content, or every stock tick would bust the page cache.
- Search needs **denormalized** documents (product × compatibility). That is the most expensive derived view, so we update it incrementally and never full-rebuild it in place.

## 5. API surface (public read)

```http
GET  /v1/host products/years
GET  /v1/host products/makes?year=2014
GET  /v1/host products/models?year=2014&make=acme
GET  /v1/host-products/configs?category=appliance&brand=acme&model=model-x      → [{hostProductId, variant}]
GET  /v1/host products/decode?serial number=…                                   → {hostProductId}

GET  /v1/search?q=replacement+filters&hostProductId=V123&brand=…&inStock=true&sort=price&cursor=…
     → {results:[{productId, title, price*, fits:true}], facets:{brand:[…], position:[…]}, nextCursor}

GET  /v1/products/{productId}                                    → content (cacheable, long TTL, ETag)
GET  /v1/products/{productId}/compatibility?hostProductId=V123             → {fits:true, notes:"excludes pro variant"}
GET  /v1/offers?skus=A,B,C&zip=90802                             → [{sku, price, promo, qty, dc, eta, quoteId}]
```

*Price in search results comes from the index and can be up to minutes stale. The PDP and cart always call `/offers`.

**Internal contract with the order system**
- `quoteId` = signed token `{sku, price, currency, expiresAt}`. Checkout re-validates it. If it has expired or changed, the order system re-quotes and shows the shopper the change **before** authorization. The catalog never reserves stock. Allocation belongs to the order system.

## 6. Ingestion contract (supplier-facing)

| Feed | Format | Cadence | Idempotency key | Ordering guard |
|---|---|---|---|---|
| Compatibility / compatibility | XML / CSV | Weekly/full + daily delta | `supplierId + fileSha256` | `feedVersion` per supplier |
| Product content | XML / CSV | Daily | `supplierId + fileSha256` | `feedVersion` |
| Price | CSV / API | Hourly–daily | `supplierId + sku + effectiveAt` | `effectiveAt` monotonic |
| Stock | CSV / API / EDI 846 | 1–15 min | `supplierId + sku + asOf` | `asOf` monotonic per (sku, location) |

The same file uploaded twice is a no-op. A row older than what we already applied is dropped and counted.

## 7. Success metrics

- **Business:** search → PDP CTR, "fits my host product" usage rate, add-to-cart rate, and **compatibility-related return rate** (the north star for data quality).
- **Platform:** p99 latency per endpoint, edge hit ratio, freshness lag (p95 per feed type), DLQ depth, quarantine rate per supplier, cost per 1k requests.

