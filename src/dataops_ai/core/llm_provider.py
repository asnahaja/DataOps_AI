# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
# Import abc for abstract provider interface definition
from abc import ABC, abstractmethod
# Import json for deterministic mock and JSON extraction helpers
import json
# Import time for measuring request latency and retry backoff
import time
# Import Any for flexible provider metadata and payloads
from typing import Any

# Import httpx for local Ollama and HTTP LLM API calls
import httpx
# Import BaseModel and Field for typed LLM responses
from pydantic import BaseModel, Field

# Import logger and settings from core package
from dataops_ai.core.config import settings
from dataops_ai.core.logging import get_logger

# Initialize module logger for LLM provider operations
logger = get_logger(__name__)


# ==========================================
# SECTION 2: PROVIDER REQUEST & RESPONSE MODELS
# ==========================================
# Define normalized LLM generation request payload
class LLMRequest(BaseModel):
    # Prompt text sent to the model
    prompt: str = Field(..., min_length=1)
    # Optional system instruction guiding model behavior
    system_prompt: str | None = None
    # Optional model override for this call
    model: str | None = None
    # Sampling temperature for generation
    temperature: float = Field(default=0.1, ge=0.0, le=2.0)
    # Maximum output tokens requested
    max_tokens: int = Field(default=800, ge=1, le=8192)
    # Optional Pydantic model class to validate structured JSON output
    response_schema: type[BaseModel] | None = None
    # Optional correlation metadata (incident_id, workflow_id, agent_name)
    metadata: dict[str, Any] = Field(default_factory=dict)


# Define normalized LLM response with telemetry and structured data
class LLMResponse(BaseModel):
    # Provider identifier that served the response
    provider: str
    # Model identifier used for generation
    model: str
    # Raw text output returned by the model or mock
    content: str
    # Parsed dictionary when structured schema validation is requested
    structured_output: dict[str, Any] | None = None
    # End-to-end call duration in milliseconds
    latency_ms: float = 0.0
    # Input token count if reported by backend
    prompt_tokens: int = 0
    # Output token count if reported by backend
    completion_tokens: int = 0
    # Total token count across prompt and completion
    total_tokens: int = 0


# ==========================================
# SECTION 3: ABSTRACT BASE & MOCK PROVIDER
# ==========================================
# Define common contract implemented by all LLM providers
class BaseLLMProvider(ABC):
    # Provider name used in logs and responses
    provider_name: str = "base"

    # Execute prompt with timeout, retries, and latency tracking
    @abstractmethod
    def generate(self, request: LLMRequest) -> LLMResponse:
        ...


# Provide deterministic offline responses for tests and cost-free runs
class MockLLMProvider(BaseLLMProvider):
    # Set provider name to mock
    provider_name: str = "mock"

    # Return deterministic text or schema-valid JSON without external calls
    def generate(self, request: LLMRequest) -> LLMResponse:
        # Record start time for latency measurement
        start = time.perf_counter()
        # Build deterministic mock payload when a Pydantic schema is requested
        if request.response_schema is not None:
            mock_data = {
                "primary_cause": "Upstream schema drift detected in source dataset",
                "alternative_hypotheses": ["Transient task retry needed", "Delayed upstream partition"],
                "confidence": 0.88,
                "supporting_evidence_ids": ["EV-MOCK-001"],
                "contradicting_evidence_ids": [],
                "explanation": "Deterministic mock diagnosis generated for local verification.",
                "recommended_next_steps": ["Inspect schema diff and validate sandbox cast"],
            }
            # Validate mock dictionary against requested Pydantic schema when possible
            try:
                validated = request.response_schema.model_validate(mock_data)
                structured = validated.model_dump()
            except Exception:
                structured = {"mock_mode": True, "prompt_preview": request.prompt[:120]}
            # Serialize structured output as JSON string
            content = json.dumps(structured)
        else:
            # Return deterministic plain-text response for non-schema prompts
            structured = None
            content = f"[MOCK:{request.model or 'default'}] Acknowledged: {request.prompt[:160]}"

        # Compute elapsed latency in milliseconds
        elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
        # Return normalized LLMResponse with zero token cost
        return LLMResponse(
            provider=self.provider_name,
            model=request.model or "mock-deterministic-v1",
            content=content,
            structured_output=structured,
            latency_ms=elapsed_ms,
            prompt_tokens=0,
            completion_tokens=0,
            total_tokens=0,
        )


# ==========================================
# SECTION 4: LOCAL OLLAMA PROVIDER WITH RETRIES
# ==========================================
# Connect to local Ollama HTTP API with timeout and bounded retries
class OllamaLLMProvider(BaseLLMProvider):
    # Set provider name to ollama
    provider_name: str = "ollama"

    # Initialize Ollama endpoint, default model, timeout, and retry policy
    def __init__(
        self,
        base_url: str | None = None,
        default_model: str | None = None,
        timeout_seconds: float | None = None,
        max_retries: int | None = None,
    ) -> None:
        # Resolve base URL from argument or settings
        self.base_url = (base_url or settings.llm.ollama_base_url).rstrip("/")
        # Resolve default local model name
        self.default_model = default_model or settings.llm.default_ollama_model
        # Resolve per-request timeout in seconds
        self.timeout_seconds = timeout_seconds or settings.llm.timeout_seconds
        # Resolve maximum retry attempts for transient network/HTTP errors
        self.max_retries = settings.llm.max_retries if max_retries is None else max_retries

    # Send generation request to Ollama /api/generate with retries
    def generate(self, request: LLMRequest) -> LLMResponse:
        # Select target model name
        model_name = request.model or self.default_model
        # Build request body for Ollama generate endpoint
        payload: dict[str, Any] = {
            "model": model_name,
            "prompt": request.prompt,
            "stream": False,
            "options": {
                "temperature": request.temperature,
                "num_predict": request.max_tokens,
            },
        }
        # Attach system prompt when provided
        if request.system_prompt:
            payload["system"] = request.system_prompt
        # Request JSON format when a response schema is supplied
        if request.response_schema is not None:
            payload["format"] = "json"

        # Loop across allowed attempts with short backoff
        last_error: Exception | None = None
        for attempt in range(self.max_retries + 1):
            start = time.perf_counter()
            try:
                # Perform synchronous HTTP POST with configured timeout
                with httpx.Client(timeout=self.timeout_seconds) as client:
                    resp = client.post(f"{self.base_url}/api/generate", json=payload)
                    resp.raise_for_status()
                    data = resp.json()

                # Extract response text and token counts from Ollama JSON
                raw_text = str(data.get("response", ""))
                prompt_toks = int(data.get("prompt_eval_count") or 0)
                comp_toks = int(data.get("eval_count") or 0)
                elapsed_ms = round((time.perf_counter() - start) * 1000, 2)

                # Parse and validate structured output if requested
                structured: dict[str, Any] | None = None
                if request.response_schema is not None:
                    parsed_raw = json.loads(raw_text)
                    validated = request.response_schema.model_validate(parsed_raw)
                    structured = validated.model_dump()

                # Return populated LLMResponse
                return LLMResponse(
                    provider=self.provider_name,
                    model=model_name,
                    content=raw_text,
                    structured_output=structured,
                    latency_ms=elapsed_ms,
                    prompt_tokens=prompt_toks,
                    completion_tokens=comp_toks,
                    total_tokens=prompt_toks + comp_toks,
                )
            except Exception as exc:
                # Record error and log retry or failure cleanly
                last_error = exc
                logger.warning(
                    f"Ollama call failed on attempt {attempt + 1}/{self.max_retries + 1}: {exc}",
                    extra={"event_type": "llm_retry", "agent_name": request.metadata.get("agent_name")},
                )
                if attempt < self.max_retries:
                    time.sleep(0.5 * (attempt + 1))

        # Raise runtime error after exhausting retry attempts
        raise RuntimeError(f"Ollama generation failed after {self.max_retries + 1} attempts: {last_error}")