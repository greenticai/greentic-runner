//! Resolve the credential for the LLM call being made, rather than the first
//! agent found at startup. Graph turns and deep workers share this policy.

use crate::secrets::DynSecretsManager;
use greentic_aw_runtime::config::{AgentConfig, LlmProviderRef};
use greentic_aw_runtime::error::LlmError;
use greentic_aw_runtime::llm::OnDelta;
use greentic_aw_runtime::{LlmBackend, LlmRequest, LlmResponse};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

pub(crate) fn provider_slug(value: &str) -> String {
    greentic_aw_runtime::dw::provider_slug(value.trim()).to_ascii_lowercase()
}

/// An inline node keeps its prompt/model. A parent's credential belongs to
/// its provider, so a provider override must never silently reuse that key.
pub(crate) fn inherit_binding(
    provider: Option<&str>,
    model: &str,
    parent: Option<&LlmProviderRef>,
) -> LlmProviderRef {
    let provider = provider_slug(
        provider
            .filter(|p| !p.trim().is_empty())
            .or_else(|| parent.map(|p| p.provider.as_str()))
            .unwrap_or("openai"),
    );
    LlmProviderRef {
        credential_ref: parent
            .filter(|p| provider_slug(&p.provider) == provider)
            .and_then(|p| p.credential_ref.clone()),
        provider,
        model: if model.trim().is_empty() {
            parent.map(|p| p.model.clone()).unwrap_or_default()
        } else {
            model.to_string()
        },
    }
}

#[derive(Clone)]
pub(crate) struct ScopedLlmCredentials {
    secrets: DynSecretsManager,
    tenant: String,
    agents: HashMap<String, AgentConfig>,
    env_key: Option<String>,
}

impl ScopedLlmCredentials {
    pub(crate) fn new(
        secrets: DynSecretsManager,
        tenant: String,
        agents: HashMap<String, AgentConfig>,
    ) -> Self {
        let env_key = std::env::var("GREENTIC_LLM_API_KEY")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                std::env::var("OPENAI_API_KEY")
                    .ok()
                    .filter(|v| !v.trim().is_empty())
            });
        Self {
            secrets,
            tenant,
            agents,
            env_key,
        }
    }

    #[cfg(feature = "operala-in-process")]
    pub(crate) fn tenant(&self) -> &str {
        &self.tenant
    }

    #[cfg(feature = "operala-in-process")]
    pub(crate) fn agents(&self) -> &HashMap<String, AgentConfig> {
        &self.agents
    }

    /// Explicit references fail visibly when unreadable. Falling back to a
    /// different worker's key would both misroute requests and expose a secret.
    pub(crate) async fn resolve(
        &self,
        binding: &LlmProviderRef,
    ) -> Result<(LlmProviderRef, Option<String>), LlmError> {
        let mut binding = binding.clone();
        binding.provider = provider_slug(&binding.provider);
        if binding
            .credential_ref
            .as_deref()
            .is_none_or(|v| v.trim().is_empty())
        {
            let refs: BTreeSet<_> = self
                .agents
                .values()
                .filter(|a| provider_slug(&a.llm.provider) == binding.provider)
                .filter_map(|a| a.llm.credential_ref.as_deref())
                .map(str::trim)
                .filter(|r| !r.is_empty())
                .collect();
            if refs.len() > 1 {
                return Err(LlmError::BadRequest(format!(
                    "multiple credentials for provider '{}'; bind this node to an agent or credential_ref",
                    binding.provider
                )));
            }
            binding.credential_ref = refs.first().map(|r| (*r).to_string());
        }
        if let Some(reference) = binding.credential_ref.as_deref() {
            let uri = format!(
                "secrets://default/{}/_/llm/{}",
                self.tenant,
                reference.trim()
            );
            let bytes = self.secrets.read(&uri).await.map_err(|_| {
                LlmError::BadRequest(format!(
                    "LLM credential '{}' could not be read for provider '{}'",
                    reference, binding.provider
                ))
            })?;
            let key = String::from_utf8(bytes)
                .ok()
                .filter(|v| !v.trim().is_empty())
                .ok_or_else(|| {
                    LlmError::BadRequest(format!(
                        "LLM credential '{}' is empty or invalid",
                        reference
                    ))
                })?;
            return Ok((binding, Some(key.trim().to_string())));
        }
        if self.env_key.is_none()
            && super::agent_node::provider_requires_api_key(Some(&binding.provider))
        {
            return Err(LlmError::BadRequest(format!(
                "no LLM credential for provider '{}'; configure the worker's credential_ref",
                binding.provider
            )));
        }
        Ok((binding, self.env_key.clone()))
    }

    pub(crate) fn backend(
        self,
        extensions: Arc<greentic_ext_runtime::ExtensionRuntime>,
    ) -> Arc<dyn LlmBackend> {
        let extension_id = std::env::var("GREENTIC_AW_LLM_EXTENSION")
            .ok()
            .filter(|id| !id.trim().is_empty());
        let factory: BackendFactory = Arc::new(move |binding, key| {
            if let Some(id) = &extension_id {
                use greentic_aw_runtime::llm_extension::BridgeCredential;
                use greentic_aw_runtime::{ExtensionLlmBackend, RetryingLlmBackend};
                return Arc::new(RetryingLlmBackend::new(
                    ExtensionLlmBackend::new(
                        extensions.clone(),
                        id.clone(),
                        BridgeCredential {
                            provider: binding.provider.clone(),
                            model: binding.model.clone(),
                            api_key: key.unwrap_or_default(),
                            base_url: None,
                        },
                    ),
                    3,
                    std::time::Duration::from_millis(250),
                ));
            }
            super::agent_node::in_process_llm_backend_with_key(
                key,
                Some(binding.provider.clone()),
                None,
            )
        });
        Arc::new(ScopedLlmBackend {
            credentials: self,
            factory,
        })
    }
}

type BackendFactory =
    Arc<dyn Fn(&LlmProviderRef, Option<String>) -> Arc<dyn LlmBackend> + Send + Sync>;
struct ScopedLlmBackend {
    credentials: ScopedLlmCredentials,
    factory: BackendFactory,
}

impl LlmBackend for ScopedLlmBackend {
    fn complete<'a>(
        &'a self,
        mut request: LlmRequest,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>,
    > {
        Box::pin(async move {
            let (binding, key) = self.credentials.resolve(&request.provider).await?;
            request.provider = binding;
            (self.factory)(&request.provider, key)
                .complete(request)
                .await
        })
    }
    fn complete_streaming<'a>(
        &'a self,
        mut request: LlmRequest,
        on_delta: OnDelta,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>,
    > {
        Box::pin(async move {
            let (binding, key) = self.credentials.resolve(&request.provider).await?;
            request.provider = binding;
            (self.factory)(&request.provider, key)
                .complete_streaming(request, on_delta)
                .await
        })
    }
}

#[cfg(test)]
#[path = "scoped_llm_tests.rs"]
pub(crate) mod tests;
