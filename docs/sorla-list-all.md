# Bounded SoRLa pagination

`sorla.list_all` reads all pages of one list agent endpoint. Its target lives in
the payload; it is a distinct native operation so older runners reject it.

```yaml
all_lines:
  sorla.list_all:
    target: cpq
    operation: list_solution_lines_by_solution_id
    input:
      solution_id: "{{entry.solution_id}}"
    pagination:
      page_size: 100
      max_items: 10000
      max_pages: 1000
      timeout_ms: 30000
  routing:
    - to: calculate
```

The endpoint must be a `list_` agent endpoint advertised as low risk, with
integer `limit`/`offset` inputs and `items`/`limit`/`offset`/`total` output schemas.
Business actions and ambiguous or undeclared pagination contracts are refused.
Input contains business filters only; the runner owns limit and offset.
Each request preserves filters, tenant, route credentials and caller identity.
An HTTP route document is required; pagination never falls back to NATS.

The result contains `items`, `total`, `offset`, `limit`, `returned_count`,
`pages_read`, `status` and `errors`. A failed page, changed total, repeated string
record id, malformed metadata, premature empty page, timeout or resource limit
returns incomplete status and retains previously collected records. Check status
before calculating a complete estimate. A total can be null when no valid page
metadata was received; that does not mean zero matching records.

Default limits are shown above. Page size is bounded at 1000, records at 10000,
pages at 1000 and timeout at 120000 ms. These are resource limits, not assumed
collection sizes. Offset and total checks do not create a database snapshot;
concurrent changes that preserve total and distinct ids cannot be detected.

This node reads record data. Pricing, currency checks and money calculations
remain in deterministic flow components, and child execution uses `flow.foreach`.
