use super::*;
use crate::runner::scoped_llm::tests::{agent, credentials};
use serde_json::json;

#[tokio::test]
async fn deep_workers_select_their_own_key_and_binding_per_dispatch() {
    let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let calls = observed.clone();
    let handler = RuntimeOperalaNodeHandler::new("wrong-startup-key".into(), None, None, None)
        .with_credentials(credentials(vec![agent("a", "deepseek", "deepseek-key"), agent("b", "anthropic", "anthropic-key")]))
        .with_llm_factory(Arc::new(move |provider, model, key| {
            calls.lock().push((provider.to_string(), model.to_string(), key.to_string()));
            Err(anyhow::anyhow!("test factory stops before network"))
        }));
    for id in ["b", "a"] {
        let scope = DispatchScope { tenant: "acme", env: "local", target: id, operation: "run" };
        assert!(handler.build_invoker(&json!({}), &scope).await.is_err());
    }
    assert_eq!(*observed.lock(), [
        ("anthropic".into(), "test-model".into(), "anthropic-test-key".into()),
        ("deepseek".into(), "test-model".into(), "deepseek-test-key".into()),
    ]);
}

#[tokio::test]
async fn an_explicit_node_credential_wins_over_the_parent_binding() {
    let handler = RuntimeOperalaNodeHandler::new("wrong-startup-key".into(), None, None, None)
        .with_credentials(credentials(vec![agent("a", "deepseek", "deepseek-key")]))
        .with_llm_factory(Arc::new(|_, _, _| panic!("unreadable reference must fail before constructing a provider")));
    let scope = DispatchScope { tenant: "acme", env: "local", target: "a", operation: "run" };
    let result = handler.build_invoker(&json!({"llm":{"credential_ref":"unreadable-key"}}), &scope).await;
    assert!(result.err().unwrap().to_string().contains("could not be read"));
}

#[tokio::test]
async fn tenant_scope_cannot_be_changed_by_a_deep_worker_dispatch() {
    let handler = RuntimeOperalaNodeHandler::new(String::new(), None, None, None)
        .with_credentials(credentials(vec![agent("a", "deepseek", "deepseek-key")]));
    let scope = DispatchScope { tenant: "another-tenant", env: "local", target: "a", operation: "run" };
    let result = handler.build_invoker(&json!({}), &scope).await;
    assert!(result.err().unwrap().to_string().contains("tenant mismatch"));
}
