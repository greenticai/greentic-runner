use super::*;
use crate::runner::sorla_route::test_secrets::Handle;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn page(total: usize, offset: usize, limit: usize) -> Value {
    json!({"items":(offset..(offset+limit).min(total)).map(|id|json!({"id":id.to_string()})).collect::<Vec<_>>(),
        "total":total,"offset":offset,"limit":limit})
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn limits() -> Limits {
    Limits {
        page_size: 20,
        ..Limits::default()
    }
}
fn capabilities() -> Value {
    json!({"offers":[{"capability":"cap://greentic/agent-endpoints/cpq/list_lines/v1",
    "contracts":["greentic.sorx.agent-endpoint.invoke.v1"],"metadata":{
        "endpoint":{"id":"list_lines","risk":"low"},
        "input_schema":{"properties":{"limit":{"type":"integer"},"offset":{"type":"integer"}}},
        "output_schema":{"properties":{"items":{"type":"array"},"total":{"type":"integer"},"limit":{"type":"integer"},"offset":{"type":"integer"}}}
    }}]})
}

#[tokio::test]
async fn reads_every_dynamic_page_and_preserves_filters() {
    for count in [0, 1, 37, 125] {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let result = collect(
            Map::from_iter([("organization_id".into(), json!("org"))]),
            limits(),
            deadline(),
            move |input| {
                seen.fetch_add(1, Ordering::Relaxed);
                assert_eq!(input["organization_id"], "org");
                std::future::ready(Ok(page(
                    count,
                    input["offset"].as_u64().unwrap() as usize,
                    input["limit"].as_u64().unwrap() as usize,
                )))
            },
        )
        .await;
        assert_eq!(result["status"], "complete");
        assert_eq!(result["items"].as_array().unwrap().len(), count);
        assert_eq!(calls.load(Ordering::Relaxed), count.div_ceil(20).max(1));
    }
}

#[tokio::test]
async fn failed_page_keeps_prior_records_and_reports_incomplete() {
    let result = collect(Map::new(), limits(), deadline(), |input| {
        std::future::ready(if input["offset"] == 0 {
            Ok(page(37, 0, 20))
        } else {
            Err("fixture failure".into())
        })
    })
    .await;
    assert_eq!(result["status"], "incomplete");
    assert_eq!(result["returned_count"], 20);
    assert_eq!(result["errors"][0]["offset"], 20);
}

#[tokio::test]
async fn changing_totals_duplicate_records_and_premature_empty_pages_are_incomplete() {
    for fault in ["total", "duplicate", "empty", "offset", "limit"] {
        let result = collect(Map::new(), limits(), deadline(), |input| {
            let offset = input["offset"].as_u64().unwrap() as usize;
            let mut response = page(37, offset, 20);
            if offset > 0 {
                match fault {
                    "total" => response["total"] = json!(38),
                    "duplicate" => response["items"][0]["id"] = json!("0"),
                    "empty" => response["items"] = json!([]),
                    "offset" => response["offset"] = json!(0),
                    "limit" => response["limit"] = json!(0),
                    _ => unreachable!(),
                }
            }
            std::future::ready(Ok(response))
        })
        .await;
        assert_eq!(result["status"], "incomplete", "{fault}");
        assert_eq!(result["returned_count"], 20, "{fault}");
    }
}

#[tokio::test]
async fn resource_limits_never_return_partial_records_as_complete() {
    for config in [
        Limits {
            max_items: 10,
            ..limits()
        },
        Limits {
            max_pages: 1,
            ..limits()
        },
    ] {
        let result = collect(Map::new(), config, deadline(), |input| {
            std::future::ready(Ok(page(
                125,
                input["offset"].as_u64().unwrap() as usize,
                input["limit"].as_u64().unwrap() as usize,
            )))
        })
        .await;
        assert_eq!(result["status"], "incomplete");
        assert!(result["returned_count"].as_u64().unwrap() > 0);
    }
    assert!(
        Limits {
            max_items: 0,
            ..limits()
        }
        .validate()
        .is_err()
    );
    assert!(
        Limits {
            timeout_ms: 120_001,
            ..limits()
        }
        .validate()
        .is_err()
    );
}

#[tokio::test]
async fn timeout_retains_an_explicit_incomplete_result() {
    let result = collect(
        Map::new(),
        limits(),
        Instant::now() + Duration::from_millis(2),
        |_| async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(page(1, 0, 20))
        },
    )
    .await;
    assert_eq!(result["status"], "incomplete");
    assert_eq!(result["errors"][0]["kind"], "timeout");
}

#[tokio::test]
async fn http_execution_discovers_the_contract_and_preserves_caller_and_tenant() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/admin/v1/capabilities"))
        .respond_with(ResponseTemplate::new(200).set_body_json(capabilities()))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST")).and(path("/admin/v1/capabilities/invoke"))
        .and(header("X-Greentic-Tenant-Id","acme")).and(header("X-Greentic-Caller-Id","flow:fixture/all"))
        .respond_with(|request:&wiremock::Request| {
            let body:Value=serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["input"]["solution_id"],"fixture");
            assert_eq!(body["capability"],"cap://greentic/agent-endpoints/cpq/list_lines/v1");
            ResponseTemplate::new(200).set_body_json(json!({"ok":true,"result":page(37,body["input"]["offset"].as_u64().unwrap() as usize,body["input"]["limit"].as_u64().unwrap() as usize)}))
        }).expect(3).mount(&server).await;
    let route = format!(r#"{{"url":"{}","tenant":"acme"}}"#, server.uri());
    let handle = Handle::with(&[("secrets://default/acme/_/sorla/cpq", route.as_str())]);
    let payload = json!({"operation":"list_lines","input":{"solution_id":"fixture"},"pagination":{"page_size":15}});
    let result = execute(
        &*handle.manager(),
        "acme",
        None,
        "cpq",
        &payload,
        "flow:fixture/all",
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result["status"], "complete");
    assert_eq!(result["returned_count"], 37);
}

#[test]
fn refuses_non_pageable_and_ambiguous_capability_contracts() {
    let mut body = capabilities();
    assert!(pageable_capability(&body, "cpq", "list_lines").is_ok());
    body["offers"][0]["metadata"]["endpoint"]["risk"] = json!("high");
    assert!(pageable_capability(&body, "cpq", "list_lines").is_err());
    let mut body = capabilities();
    body["offers"][0]["metadata"]["output_schema"] = json!({});
    assert!(pageable_capability(&body, "cpq", "list_lines").is_err());
    let mut body = capabilities();
    let duplicate = body["offers"][0].clone();
    body["offers"].as_array_mut().unwrap().push(duplicate);
    assert!(pageable_capability(&body, "cpq", "list_lines").is_err());
}

#[tokio::test]
async fn rejects_writes_and_caller_paging_parameters_before_any_network_call() {
    let handle = Handle::with(&[]);
    for payload in [
        json!({"operation":"create_product","input":{}}),
        json!({"operation":"list_lines","input":{"offset":20}}),
    ] {
        assert!(
            execute(&*handle.manager(), "acme", None, "cpq", &payload, "fixture")
                .await
                .is_err()
        );
    }
}
