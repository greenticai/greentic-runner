//! Bounded offset pagination for a declared low-risk list agent endpoint.
//! This distinct operation fails closed on old runners and never falls back to NATS.
use greentic_secrets_lib::SecretsManager;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::future::Future;
use tokio::time::{Duration, Instant, timeout_at};

use super::sorla_route::{SorlaRouteError, resolve_route};
use super::sorx_invoker::{invoke_sor, shared_client};

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Limits {
    page_size: usize,
    max_items: usize,
    max_pages: usize,
    timeout_ms: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            page_size: 100,
            max_items: 10_000,
            max_pages: 1_000,
            timeout_ms: 30_000,
        }
    }
}
impl Limits {
    fn validate(&self) -> Result<(), String> {
        if !(1..=1_000).contains(&self.page_size)
            || !(1..=10_000).contains(&self.max_items)
            || !(1..=1_000).contains(&self.max_pages)
            || !(1..=120_000).contains(&self.timeout_ms)
        {
            return Err("invalid sorla.list_all pagination limits".into());
        }
        Ok(())
    }
}

pub(super) async fn execute(
    secrets: &dyn SecretsManager,
    tenant: &str,
    unit: Option<&str>,
    sor: &str,
    payload: &Value,
    caller: &str,
) -> Result<Option<Value>, String> {
    let limits: Limits =
        serde_json::from_value(payload.get("pagination").cloned().unwrap_or(json!({})))
            .map_err(|_| "invalid sorla.list_all pagination options")?;
    limits.validate()?;
    let input = payload
        .get("input")
        .and_then(Value::as_object)
        .cloned()
        .ok_or("sorla.list_all requires an input object")?;
    if input.contains_key("limit") || input.contains_key("offset") {
        return Err("sorla.list_all owns limit and offset; pass filters in input and page_size in pagination".into());
    }
    let action = payload
        .get("operation")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !action.starts_with("list_") {
        return Err("sorla.list_all requires a declared list_ agent endpoint".into());
    }
    let route = match resolve_route(secrets, tenant, unit, sor).await {
        Ok(route) => route,
        Err(SorlaRouteError::Missing(_)) => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    let client = shared_client();
    let deadline = Instant::now() + Duration::from_millis(limits.timeout_ms);
    let mut request = client.get(format!(
        "{}/admin/v1/capabilities",
        route.url.trim_end_matches('/')
    ));
    if let Some(token) = &route.token {
        request = request.bearer_auth(token);
    }
    let response = timeout_at(deadline, request.send())
        .await
        .map_err(|_| "sorla.list_all discovery timed out")?
        .map_err(|_| "sorla.list_all discovery failed")?;
    if !response.status().is_success() {
        return Err(format!(
            "sorla.list_all discovery rejected: status={}",
            response.status().as_u16()
        ));
    }
    let body: Value = timeout_at(deadline, response.json())
        .await
        .map_err(|_| "sorla.list_all discovery timed out")?
        .map_err(|_| "invalid sorla.list_all discovery response")?;
    let capability = pageable_capability(&body, sor, action)?;
    Ok(Some(
        collect(input, limits, deadline, |input| {
            invoke_sor(&client, &route, &capability, input, caller)
        })
        .await,
    ))
}

fn pageable_capability(body: &Value, sor: &str, action: &str) -> Result<String, String> {
    let prefix = format!("cap://greentic/agent-endpoints/{sor}/{action}/v");
    let offers = body["offers"]
        .as_array()
        .ok_or("missing capability offers")?;
    let matches: Vec<_> = offers
        .iter()
        .filter(|offer| {
            offer["capability"]
                .as_str()
                .is_some_and(|uri| uri.starts_with(&prefix))
                && offer["contracts"].as_array().is_some_and(|values| {
                    values
                        .iter()
                        .any(|value| value == "greentic.sorx.agent-endpoint.invoke.v1")
                })
                && offer
                    .pointer("/metadata/endpoint/id")
                    .and_then(Value::as_str)
                    == Some(action)
                && offer
                    .pointer("/metadata/endpoint/risk")
                    .and_then(Value::as_str)
                    == Some("low")
        })
        .collect();
    if matches.len() != 1 {
        return Err("no unambiguous low-risk list agent endpoint for sorla.list_all".into());
    }
    let offer = matches[0];
    for (schema, field, kind) in [
        ("input_schema", "limit", "integer"),
        ("input_schema", "offset", "integer"),
        ("output_schema", "items", "array"),
        ("output_schema", "limit", "integer"),
        ("output_schema", "offset", "integer"),
        ("output_schema", "total", "integer"),
    ] {
        if offer["metadata"][schema]["properties"][field]["type"] != kind {
            return Err(
                "sorla.list_all requires declared items/limit/offset/total pagination schemas"
                    .into(),
            );
        }
    }
    Ok(offer["capability"]
        .as_str()
        .expect("validated capability")
        .into())
}

async fn collect<F, Fut>(
    mut input: Map<String, Value>,
    limits: Limits,
    deadline: Instant,
    mut fetch: F,
) -> Value
where
    F: FnMut(Value) -> Fut,
    Fut: Future<Output = Result<Value, String>>,
{
    let mut items = Vec::new();
    let mut ids = BTreeSet::new();
    let mut total = None;
    let mut pages = 0;
    let mut errors = Vec::new();
    loop {
        if pages >= limits.max_pages {
            errors.push(json!({"kind":"page_limit"}));
            break;
        }
        let offset = items.len();
        let requested = limits.page_size.min(limits.max_items - offset);
        input.insert("limit".into(), json!(requested));
        input.insert("offset".into(), json!(offset));
        let page = match timeout_at(deadline, fetch(Value::Object(input.clone()))).await {
            Ok(Ok(page)) => page,
            Ok(Err(error)) => {
                errors.push(json!({"kind":"page_failed","offset":offset,"message":error}));
                break;
            }
            Err(_) => {
                errors.push(json!({"kind":"timeout","offset":offset}));
                break;
            }
        };
        pages += 1;
        let Some(batch) = page["items"].as_array() else {
            errors.push(json!({"kind":"invalid_page","offset":offset}));
            break;
        };
        let (Some(page_total), Some(page_offset), Some(page_limit)) = (
            page["total"].as_u64(),
            page["offset"].as_u64(),
            page["limit"].as_u64(),
        ) else {
            errors.push(json!({"kind":"invalid_page_metadata","offset":offset}));
            break;
        };
        if page_offset != offset as u64
            || page_limit == 0
            || page_limit > requested as u64
            || batch.len() as u64 > page_limit
            || offset as u64 + batch.len() as u64 > page_total
            || total.is_some_and(|previous| previous != page_total)
        {
            errors.push(json!({"kind":"inconsistent_page","offset":offset}));
            break;
        }
        total = Some(page_total);
        if batch
            .iter()
            .filter_map(|item| item.get("id").and_then(Value::as_str))
            .any(|id| !ids.insert(id.to_string()))
        {
            errors.push(json!({"kind":"duplicate_record","offset":offset}));
            break;
        }
        items.extend(batch.iter().cloned());
        if items.len() as u64 == page_total {
            break;
        }
        if batch.is_empty() {
            errors.push(json!({"kind":"empty_page_before_total","offset":offset}));
            break;
        }
        if page_total > limits.max_items as u64 {
            errors.push(json!({"kind":"item_limit","total":page_total}));
            break;
        }
    }
    json!({"items":items,"total":total,"offset":0,"limit":limits.page_size,"returned_count":items.len(),
        "pages_read":pages,"status":if errors.is_empty(){"complete"}else{"incomplete"},"errors":errors})
}

#[cfg(test)]
#[path = "sorla_list_all_tests.rs"]
mod tests;
