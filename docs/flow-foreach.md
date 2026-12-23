# Bounded child-flow iteration

`flow.foreach` invokes an existing non-interactive flow once for every runtime
item. It is a distinct native operation; old runners reject it rather than
silently executing only one child. Pack exporters must classify the bare
`flow.foreach` id as native, without treating suffixed component ids as native.

```yaml
price_products:
  flow.foreach:
    flow_id: calculate_product_price
    items: "{{node.prepare_inputs.result.lines}}"
    input:
      currency_code: "{{entry.currency_code}}"
    continue_on_error: true
    max_items: 1000
  routing:
    - to: aggregate
```

Each item must be an object of child inputs. Declared child parameters are bound
from that input before defaults and required-parameter checks, including optional
parameters without defaults. Undeclared input fields do not become variables. Item fields override shared input
fields. All inputs and the resource limit are checked before any child runs.
The default limit is 1,000, with a ceiling of 10,000. This is a resource bound,
not an assumed collection size. Nested iterations share a 10,000-item budget
and have a 32-level nesting limit. Ordinary graph-cycle protection is unchanged.

The result contains `status`, requested/processed/succeeded/failed/unprocessed
counts, `errors`, and an ordered `items` array. Every item retains its index,
input, output, status and errors, including placeholders for items not run.
Thrown child errors and explicit incomplete child results are collected. A
failed item does not prevent later items from running unless
`continue_on_error` is false. Partial work is never returned as complete.

Children must finish without parking. They inherit the caller's existing
execution context through the normal child-call path. Return structured data
from the child's last non-rendering node. Intermediate variables are not an
implicit return value, and no form or card is required.

Pricing selection, decimal arithmetic, currency checks and aggregation belong
to deterministic calculation components in the child/parent flows. This native
operation does not calculate a price, combine currencies, create business
records or decide discount policy.

The existing outer turn-retry policy is unchanged. Child flows with external
effects still need idempotency; handled item failures do not force a batch retry.
