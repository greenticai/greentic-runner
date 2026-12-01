use super::*;
use greentic_aw_runtime::config::AgentLimits;
use serde_json::json;

struct MapSecrets(HashMap<String, Vec<u8>>);
#[async_trait::async_trait]
impl greentic_secrets_lib::SecretsManager for MapSecrets {
    async fn read(&self, uri: &str) -> greentic_secrets_lib::Result<Vec<u8>> {
        self.0
            .get(uri)
            .cloned()
            .ok_or_else(|| greentic_secrets_lib::SecretError::NotFound(uri.into()))
    }
    async fn write(&self, _: &str, _: &[u8]) -> greentic_secrets_lib::Result<()> {
        Ok(())
    }
    async fn delete(&self, _: &str) -> greentic_secrets_lib::Result<()> {
        Ok(())
    }
}

fn binding(provider: &str, reference: Option<&str>) -> LlmProviderRef {
    LlmProviderRef {
        provider: provider.into(),
        model: "test-model".into(),
        credential_ref: reference.map(str::to_string),
    }
}

pub(crate) fn agent(id: &str, provider: &str, reference: &str) -> AgentConfig {
    AgentConfig {
        agent_id: id.into(),
        system_prompt: "test".into(),
        tools: vec![],
        guardrails: vec![],
        llm: binding(provider, Some(reference)),
        limits: AgentLimits::default(),
        memory: None,
        knowledge: None,
        conversational: false,
        opening_message: None,
        on_text_while_parked: Default::default(),
    }
}

pub(crate) fn credentials(agents: Vec<AgentConfig>) -> ScopedLlmCredentials {
    ScopedLlmCredentials {
        secrets: Arc::new(MapSecrets(HashMap::from([
            (
                "secrets://default/acme/_/llm/deepseek-key".into(),
                b"deepseek-test-key".to_vec(),
            ),
            (
                "secrets://default/acme/_/llm/anthropic-key".into(),
                b"anthropic-test-key".to_vec(),
            ),
        ]))),
        tenant: "acme".into(),
        env_key: None,
        agents: agents
            .into_iter()
            .map(|a| (a.agent_id.clone(), a))
            .collect(),
    }
}

#[tokio::test]
async fn graph_turns_resolve_their_own_provider_credentials_without_env() {
    let creds = credentials(vec![
        agent("a", "deepseek", "deepseek-key"),
        agent("b", "anthropic", "anthropic-key"),
    ]);
    let (_, key) = creds
        .resolve(&binding("provider.llm.deepseek.chat", None))
        .await
        .unwrap();
    assert_eq!(key.as_deref(), Some("deepseek-test-key"));
    let (_, key) = creds.resolve(&binding("anthropic", None)).await.unwrap();
    assert_eq!(key.as_deref(), Some("anthropic-test-key"));
}

#[tokio::test]
async fn an_unreadable_explicit_credential_never_uses_another_key() {
    let mut creds = credentials(vec![agent("a", "deepseek", "deepseek-key")]);
    creds.env_key = Some("host-key-must-not-leak".into());
    let error = creds
        .resolve(&binding("deepseek", Some("missing")))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("could not be read"));
    assert!(!error.to_string().contains("host-key-must-not-leak"));
}

#[tokio::test]
async fn two_credentials_for_one_provider_require_an_explicit_binding() {
    let creds = credentials(vec![
        agent("a", "deepseek", "deepseek-key"),
        agent("b", "deepseek", "other-key"),
    ]);
    assert!(
        creds
            .resolve(&binding("deepseek", None))
            .await
            .unwrap_err()
            .to_string()
            .contains("multiple credentials")
    );
    assert!(
        creds
            .resolve(&binding("deepseek", Some("deepseek-key")))
            .await
            .is_ok()
    );
}

#[test]
fn specialists_and_supervisors_inherit_credentials_only_for_the_same_provider() {
    let parent = binding("deepseek", Some("deepseek-key"));
    assert_eq!(inherit_binding(None, "", Some(&parent)), parent);
    assert_eq!(
        inherit_binding(
            Some("provider.llm.deepseek.chat"),
            "specialist-model",
            Some(&parent)
        )
        .credential_ref,
        parent.credential_ref
    );
    assert!(
        inherit_binding(Some("anthropic"), "claude-model", Some(&parent))
            .credential_ref
            .is_none()
    );
}

#[tokio::test]
async fn keyless_local_providers_do_not_require_a_global_api_key() {
    let creds = credentials(vec![]);
    assert!(
        creds
            .resolve(&binding("ollama", None))
            .await
            .unwrap()
            .1
            .is_none()
    );
    assert!(creds.resolve(&binding("openai", None)).await.is_err());
}

struct EchoBackend;
impl LlmBackend for EchoBackend {
    fn complete<'a>(
        &'a self,
        request: LlmRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>,
    > {
        Box::pin(async move {
            Ok(LlmResponse {
                content: Some(request.provider.provider),
                tool_calls: vec![],
                tokens_in: 1,
                tokens_out: 1,
            })
        })
    }
}

#[tokio::test]
async fn actual_backend_dispatch_preserves_scoped_keys_and_streaming() {
    let backend = ScopedLlmBackend {
        credentials: credentials(vec![agent("a", "deepseek", "deepseek-key")]),
        factory: Arc::new(|provider, key| {
            assert_eq!(provider.provider, "deepseek");
            assert_eq!(key.as_deref(), Some("deepseek-test-key"));
            Arc::new(EchoBackend)
        }),
    };
    let request = || {
        serde_json::from_value::<LlmRequest>(json!({
            "system_prompt": "test", "history": [], "tools": [],
            "provider": binding("provider.llm.deepseek.chat", None),
        }))
        .unwrap()
    };
    assert_eq!(
        backend
            .complete(request())
            .await
            .unwrap()
            .content
            .as_deref(),
        Some("deepseek")
    );
    let deltas = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let received = deltas.clone();
    backend
        .complete_streaming(
            request(),
            Box::new(move |delta| received.lock().push(delta.to_string())),
        )
        .await
        .unwrap();
    assert_eq!(*deltas.lock(), ["deepseek"]);
}
