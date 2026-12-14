//! Bounded sequential child-flow iteration. Input validation completes before
//! the first child runs; per-item failures remain data instead of forcing a
//! whole-batch retry. The existing outer turn-retry policy is unchanged.
//! This owns iteration, not pricing policy.
use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::future::Future;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
tokio::task_local! { static BUDGET: Arc<AtomicUsize>; static DEPTH: usize; }

pub(super) const MAX_ITEMS: usize = 10_000;
fn default_limit() -> usize {
    1_000
}
fn yes() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ForEach {
    pub flow_id: String,
    pub items: Vec<Value>,
    #[serde(default)]
    pub input: Map<String, Value>,
    #[serde(default = "default_limit")]
    pub max_items: usize,
    #[serde(default = "yes")]
    pub continue_on_error: bool,
}

impl ForEach {
    pub fn validate(&self) -> Result<()> {
        if self.flow_id.trim().is_empty() {
            bail!("flow.foreach requires a non-empty flow_id");
        }
        if !(1..=MAX_ITEMS).contains(&self.max_items) {
            bail!("flow.foreach max_items must be between 1 and {MAX_ITEMS}");
        }
        if self.items.len() > self.max_items {
            bail!(
                "flow.foreach received {} items, exceeding max_items {}; no child was run",
                self.items.len(),
                self.max_items
            );
        }
        if self.items.iter().any(|item| !item.is_object()) {
            bail!("flow.foreach items must be child-input objects; no child was run");
        }
        Ok(())
    }
}

fn incomplete(output: &Value) -> bool {
    let failed = |value: &Value| matches!(value.as_str(), Some("incomplete" | "failed" | "error"));
    failed(&output["status"])
        || failed(&output["calculation_status"])
        || output.pointer("/metadata/error_kind").is_some()
        || output.get("result").is_some_and(incomplete)
        || output.get("output").is_some_and(incomplete)
        || output
            .as_array()
            .is_some_and(|items| items.iter().any(incomplete))
}

pub(super) async fn collect<F, Fut>(call: ForEach, invoke: F) -> Result<Value>
where
    F: FnMut(Value) -> Fut,
    Fut: Future<Output = Result<Value>>,
{
    call.validate()?;
    let depth = DEPTH.try_with(|depth| *depth).unwrap_or(0);
    if depth >= 32 {
        bail!("flow.foreach nesting exceeds 32 levels");
    }
    let budget = BUDGET
        .try_with(Arc::clone)
        .unwrap_or_else(|_| Arc::new(AtomicUsize::new(MAX_ITEMS)));
    BUDGET
        .scope(budget, DEPTH.scope(depth + 1, collect_inner(call, invoke)))
        .await
}

async fn collect_inner<F, Fut>(call: ForEach, mut invoke: F) -> Result<Value>
where
    F: FnMut(Value) -> Fut,
    Fut: Future<Output = Result<Value>>,
{
    let requested = call.items.len();
    let mut results = Vec::with_capacity(requested);
    let mut failed = 0;
    let mut processed = 0;
    let mut pending = call.items.into_iter().enumerate().peekable();
    while pending.peek().is_some() {
        let remaining = BUDGET.with(|budget| {
            budget.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            })
        });
        if remaining.is_err() {
            break;
        }
        let (index, item) = pending.next().expect("pending item");
        let mut input = call.input.clone();
        // Validation above makes this total. Item fields override common inputs.
        input.extend(item.as_object().expect("validated input object").clone());
        let (output, errors, bad) = match invoke(Value::Object(input)).await {
            Ok(output) => {
                let bad = incomplete(&output);
                (output, json!([]), bad)
            }
            Err(error) => (
                Value::Null,
                json!([{"message": format!("{error:#}")}]),
                true,
            ),
        };
        processed += 1;
        failed += usize::from(bad);
        results.push(json!({"index": index, "input": item, "output": output,
            "status": if bad {"incomplete"} else {"complete"}, "errors": errors}));
        if bad && !call.continue_on_error {
            break;
        }
    }
    for (index, item) in pending {
        results.push(
            json!({"index":index, "input":item, "output":null, "status":"incomplete",
            "errors":[{"message":"Child was not run: iteration limit or stop-on-error policy"}]}),
        );
    }
    Ok(json!({
        "status": if failed == 0 && processed == requested {"complete"} else {"incomplete"},
        "requested_count": requested, "processed_count": processed,
        "succeeded_count": processed - failed, "failed_count": failed,
        "unprocessed_count": requested - processed, "items": results,
        "errors": if processed < requested && (failed == 0 || call.continue_on_error) {
            json!([{"message":"flow.foreach shared child-call budget exhausted"}])
        } else {json!([])},
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn call(items: Vec<Value>) -> ForEach {
        serde_json::from_value(json!({"flow_id":"price", "items":items,
            "input":{"currency":"QAR", "quantity":1}}))
        .unwrap()
    }

    #[tokio::test]
    async fn dynamic_counts_and_inputs_are_preserved() {
        for count in [0, 1, 37, 125] {
            let mut invoked = 0;
            let output = collect(
                call(
                    (0..count)
                        .map(|i| json!({"product_id":i,"quantity":3}))
                        .collect(),
                ),
                |input| {
                    invoked += 1;
                    async move {
                        assert_eq!(input["currency"], "QAR");
                        assert_eq!(input["quantity"], 3);
                        Ok(input)
                    }
                },
            )
            .await
            .unwrap();
            assert_eq!(invoked, count);
            assert_eq!(output["processed_count"], count);
            assert_eq!(output["status"], "complete");
        }
    }

    #[tokio::test]
    async fn failed_child_does_not_omit_later_products() {
        let output = collect(
            call(vec![
                json!({"id":"a"}),
                json!({"id":"b"}),
                json!({"id":"c"}),
            ]),
            |input| async move {
                if input["id"] == "b" {
                    bail!("pricing unavailable");
                }
                Ok(json!({"status":"complete", "id":input["id"]}))
            },
        )
        .await
        .unwrap();
        assert_eq!(output["status"], "incomplete");
        assert_eq!(output["processed_count"], 3);
        assert_eq!(output["items"][1]["input"]["id"], "b");
        assert_eq!(output["items"][2]["output"]["id"], "c");
        assert_eq!(output["failed_count"], 1);
    }

    #[tokio::test]
    async fn structured_incomplete_and_stop_policy_are_explicit() {
        for child in [
            json!({"result":{"calculation_status":"incomplete"}}),
            json!({"result":{"output":{"calculation_status":"incomplete"}}}),
        ] {
            let mut input = call(vec![json!({}), json!({})]);
            input.continue_on_error = false;
            let output = collect(input, |_| std::future::ready(Ok(child.clone())))
                .await
                .unwrap();
            assert_eq!(output["status"], "incomplete");
            assert_eq!(output["processed_count"], 1);
            assert_eq!(output["unprocessed_count"], 1);
        }
    }

    #[tokio::test]
    async fn shared_budget_and_nesting_fail_explicitly_without_losing_items() {
        let output = BUDGET
            .scope(
                Arc::new(AtomicUsize::new(1)),
                collect(
                    call(vec![json!({"id":"a"}), json!({"id":"b"})]),
                    |_| async { Ok(json!({})) },
                ),
            )
            .await
            .unwrap();
        assert_eq!(output["status"], "incomplete");
        assert_eq!(output["processed_count"], 1);
        assert_eq!(output["unprocessed_count"], 1);
        assert_eq!(output["items"].as_array().unwrap().len(), 2);
        assert_eq!(output["items"][1]["input"]["id"], "b");
        let too_deep = DEPTH
            .scope(32, collect(call(vec![]), |_| async { Ok(json!({})) }))
            .await;
        assert!(too_deep.is_err());
    }

    #[tokio::test]
    async fn reject_invalid_batch_before_any_child_runs() {
        let mut limit = call(vec![json!({}), json!({})]);
        limit.max_items = 1;
        let mut bad_limit = call(vec![]);
        bad_limit.max_items = MAX_ITEMS + 1;
        for input in [limit, bad_limit, call(vec![json!({}), json!("invalid")])] {
            assert!(
                collect(input, |_| async { panic!("must not invoke a child") })
                    .await
                    .is_err()
            );
        }
    }
}
