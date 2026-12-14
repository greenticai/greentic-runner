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
