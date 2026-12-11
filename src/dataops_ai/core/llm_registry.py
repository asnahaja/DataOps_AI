# ==========================================
# SECTION 1: IMPORTS & PROVIDER REGISTRY
# ==========================================
# Import settings and provider implementations
from dataops_ai.core.config import settings
from dataops_ai.core.llm_provider import BaseLLMProvider, MockLLMProvider, OllamaLLMProvider


# ==========================================
# SECTION 2: PROVIDER FACTORY FUNCTION
# ==========================================
# Resolve and instantiate an LLM provider by name with safe fallback to mock
def get_llm_provider(provider_name: str | None = None, model: str | None = None) -> BaseLLMProvider:
    # Normalize requested provider name to lowercase
    selected = (provider_name or settings.llm_provider or settings.llm.default_provider).strip().lower()

    # Return local Ollama provider configured for D: drive models
    if selected == "ollama":
        return OllamaLLMProvider(default_model=model or settings.llm.default_ollama_model)

    # Default to deterministic mock provider for offline/test execution
    return MockLLMProvider()