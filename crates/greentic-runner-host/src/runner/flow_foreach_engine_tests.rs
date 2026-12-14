use super::tests::{host_flow_for_test, jump_ctx, jump_test_engine};
use super::*;
use greentic_types::{
    FlowComponentRef, FlowId, FlowKind, InputMapping, OutputMapping, TelemetryHints,
};
use std::collections::BTreeMap;

fn parent(items: Vec<Value>, child: &str) -> HostFlow {
    let id = NodeId::from_str("each").unwrap();
    let node = Node {
        id: id.clone(),
        component: FlowComponentRef {
            id: "flow.foreach".parse().unwrap(),
            pack_alias: None,
            operation: None,
        },
        input: InputMapping {
            mapping: json!({"flow_id":child,"items":items,"input":{"currency":"QAR"}}),
        },
        output: OutputMapping {
            mapping: Value::Null,
        },
        err_map: None,
        routing: Routing::End,
        telemetry: TelemetryHints::default(),
        conversational: false,
    };
    HostFlow::from(Flow {
        schema_version: "1.0".into(),
        id: FlowId::from_str("solution").unwrap(),
        kind: FlowKind::Messaging,
        entrypoints: BTreeMap::from([("default".into(), Value::String("each".into()))]),
        nodes: [(id, node)].into_iter().collect(),
        metadata: Default::default(),
    })
}

#[tokio::test]
async fn flow_foreach_executes_real_child_flows_without_a_card_or_graph_cycle() {
    for count in [0, 1, 37, 125] {
        let engine = jump_test_engine();
        let mut child = host_flow_for_test("price", &["calculate"], Some("calculate"));
        child.nodes.values_mut().next().unwrap().payload_expr = json!({
            "product_id":"{{entry.product_id}}", "currency":"{{entry.currency}}"
        });
        engine.flow_cache.write().insert(
            FlowKey {
                pack_id: "test-pack".into(),
                flow_id: "price".into(),
            },
            child,
        );
        engine.flow_cache.write().insert(
            FlowKey {
                pack_id: "test-pack".into(),
                flow_id: "solution".into(),
            },
            parent(
                (0..count).map(|id| json!({"product_id":id})).collect(),
                "price",
            ),
        );
        let output = engine
            .execute(jump_ctx("solution"), json!({}))
            .await
            .unwrap();
        assert!(matches!(output.status, FlowStatus::Completed));
        assert_eq!(output.output["status"], "complete");
        assert_eq!(output.output["processed_count"], count);
        if count > 0 {
            assert_eq!(output.output["items"][0]["output"][0]["currency"], "QAR");
        }
    }
}

#[tokio::test]
async fn flow_foreach_collects_runtime_failures_for_every_identifiable_input() {
    let engine = jump_test_engine();
    engine.flow_cache.write().insert(
        FlowKey {
            pack_id: "test-pack".into(),
            flow_id: "solution".into(),
        },
        parent(
            vec![json!({"product_id":"a"}), json!({"product_id":"b"})],
            "missing-price",
        ),
    );
    for session in [None, Some("demo-session")] {
        let mut ctx = jump_ctx("solution");
        ctx.session_id = session;
        let output = engine.execute(ctx, json!({})).await.unwrap();
        assert_eq!(output.output["status"], "incomplete");
        assert_eq!(output.output["failed_count"], 2);
        assert_eq!(output.output["items"][1]["input"]["product_id"], "b");
    }
}

#[tokio::test]
async fn flow_foreach_binds_declared_child_parameters_before_defaults_and_required_checks() {
    let engine = jump_test_engine();
    let mut child = host_flow_for_test("price", &["calculate"], Some("calculate"));
    child.input_vars = vec!["product_id".into(), "quantity".into(), "currency".into()];
    child.required_vars = vec!["product_id".into()];
    child.vars_init.insert("currency".into(), json!("USD"));
    child.nodes.values_mut().next().unwrap().payload_expr = json!({
        "product_id":"{{vars.product_id}}", "quantity":"{{vars.quantity}}", "currency":"{{vars.currency}}", "variables":"{{vars}}"
    });
    engine.flow_cache.write().insert(
        FlowKey {
            pack_id: "test-pack".into(),
            flow_id: "price".into(),
        },
        child,
    );
    engine.flow_cache.write().insert(
        FlowKey {
            pack_id: "test-pack".into(),
            flow_id: "solution".into(),
        },
        parent(
            vec![json!({"product_id":"p1","quantity":3,"untrusted":true})],
            "price",
        ),
    );
    let result = engine
        .execute(jump_ctx("solution"), json!({}))
        .await
        .unwrap();
    assert_eq!(result.output["status"], "complete");
    let output = &result.output["items"][0]["output"][0];
    assert_eq!(output["product_id"], "p1");
    assert_eq!(output["quantity"], 3);
    assert_eq!(output["currency"], "QAR");
    assert!(output["variables"].get("untrusted").is_none());
}

#[tokio::test]
async fn flow_input_binding_is_explicit_and_does_not_change_ordinary_ingress_variables() {
    let engine = jump_test_engine();
    let mut child = host_flow_for_test("price", &["calculate"], Some("calculate"));
    child.input_vars = vec!["currency".into()];
    child.vars_init.insert("currency".into(), json!("USD"));
    child.nodes.values_mut().next().unwrap().payload_expr = json!({"currency":"{{vars.currency}}"});
    engine.flow_cache.write().insert(
        FlowKey {
            pack_id: "test-pack".into(),
            flow_id: "price".into(),
        },
        child,
    );
    let ordinary = engine
        .execute(jump_ctx("price"), json!({"currency":"QAR"}))
        .await
        .unwrap();
    assert_eq!(ordinary.output[0]["currency"], "USD");
    let explicit = engine
        .execute_with_inputs(jump_ctx("price"), json!({"currency":"QAR"}))
        .await
        .unwrap();
    assert_eq!(explicit.output[0]["currency"], "QAR");
}
