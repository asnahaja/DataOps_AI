
# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================

# Import abc for abstract provider interface definition
from abc import ABC, abstractmethod

# Import json for deterministic mock response serialization
import json

# Import time for latency measurement and retry backoff
import time

# Import Any for flexible provider metadata and payloads
from typing import Any

# Import httpx for local Ollama HTTP API communication
import httpx

# Import BaseModel and Field for typed LLM request/response models
# Import ValidationError to distinguish schema failures from network failures
from pydantic import BaseModel, Field, ValidationError

# Import application settings
from dataops_ai.core.config import settings

# Import structured logging
from dataops_ai.core.logging import get_logger


# Initialize module logger
logger = get_logger(__name__)


# ==========================================
# SECTION 2: PROVIDER REQUEST & RESPONSE MODELS
# ==========================================

# Define normalized LLM generation request
class LLMRequest(BaseModel):

    # Prompt text sent to the model
    prompt: str = Field(..., min_length=1)

    # Optional system instruction
    system_prompt: str | None = None

    # Optional model override
    model: str | None = None

    # Sampling temperature
    temperature: float = Field(default=0.1, ge=0.0, le=2.0)

    # Maximum generated tokens
    max_tokens: int = Field(default=800, ge=1, le=8192)

    # Optional Pydantic schema for structured output
    response_schema: type[BaseModel] | None = None

    # Correlation metadata
    metadata: dict[str, Any] = Field(default_factory=dict)


# Define normalized LLM response
class LLMResponse(BaseModel):

    # Provider identifier
    provider: str

    # Actual model identifier
    model: str

    # Raw generated text
    content: str

    # Validated structured output
    structured_output: dict[str, Any] | None = None

    # Generation latency in milliseconds
    latency_ms: float = 0.0

    # Input token count
    prompt_tokens: int = 0

    # Output token count
    completion_tokens: int = 0

    # Total token count
    total_tokens: int = 0


# ==========================================
# SECTION 3: ABSTRACT BASE & MOCK PROVIDER
# ==========================================

# Define common provider interface
class BaseLLMProvider(ABC):

    # Provider identifier
    provider_name: str = "base"

    # Abstract generation contract
    @abstractmethod
    def generate(self, request: LLMRequest) -> LLMResponse:
        ...


# Provide deterministic offline responses
class MockLLMProvider(BaseLLMProvider):

    # Provider identifier
    provider_name: str = "mock"

    # Generate deterministic mock response
    def generate(self, request: LLMRequest) -> LLMResponse:

        # Start latency measurement
        start = time.perf_counter()

        # Handle structured response requests
        if request.response_schema is not None:


            # Read incident context supplied by the RCA node
            failure_type = str(
                request.metadata.get("failure_type") or "unknown"
            ).lower()

            evidence_registry = request.metadata.get(
                "evidence_registry", []
            )

            # Match evidence against the reported incident type
            evidence_keywords = {
                "null_spike": (
                    "null", "missing", "null_count",
                    "null_ratio", "null_rate",
                ),
                "duplicate_records": (
                    "duplicate", "duplicates",
                    "duplicate_count",
                ),
                "schema_drift": (
                    "schema", "column_type", "type_mismatch",
                    "missing_column", "unexpected_column",
                    "unexpected",
                ),
            }

            keywords = evidence_keywords.get(
                failure_type,
                tuple(failure_type.replace("_", " ").split()),
            )

            supporting_ids = []
            seen_ids = set()

            for item in evidence_registry:
                evidence_id = item.get("evidence_id")
                payload = item.get("structured_payload", {})

                if not evidence_id or evidence_id in seen_ids:
                    continue

                # Match only against the actual evidence payload
                evidence_text = json.dumps(
                    payload, default=str
                ).lower()

                if keywords and any(
                    keyword in evidence_text
                    for keyword in keywords
                ):
                    supporting_ids.append(evidence_id)
                    seen_ids.add(evidence_id)

            # Describe the observed incident without inventing
            # an underlying cause that the evidence cannot establish
            if supporting_ids:
                if failure_type == "null_spike":
                    primary_cause = (
                        "Null-rate threshold breach confirmed "
                        "by the collected pipeline evidence"
                    )
                elif failure_type == "duplicate_records":
                    primary_cause = (
                        "Duplicate records detected in the "
                        "collected incident evidence"
                    )
                elif failure_type == "schema_drift":
                    primary_cause = (
                        "Schema-related inconsistency detected "
                        "in the collected evidence"
                    )
                else:
                    primary_cause = (
                        f"Evidence supports the reported "
                        f"{failure_type} incident"
                    )

                confidence = 0.72
                explanation = (
                    "The finding is based on matching evidence "
                    f"records: {supporting_ids}. The underlying "
                    "mechanism may require further investigation."
                )
            else:
                primary_cause = (
                    "Insufficient evidence to determine "
                    "the primary cause"
                )
                confidence = 0.35
                explanation = (
                    "The available evidence does not establish "
                    "a supported primary cause. Further investigation "
                    "is required."
                )

            # Construct deterministic, evidence-aware RCA
            mock_data = {
                "primary_cause": primary_cause,
                "alternative_hypotheses": [],
                "confidence": confidence,
                "supporting_evidence_ids": supporting_ids,
                "contradicting_evidence_ids": [],
                "explanation": explanation,
                "recommended_next_steps": [
                    "Collect additional evidence to identify "
                    "the underlying cause",
                    "Validate the findings before remediation",
                ],
            }

            # Validate against the requested Pydantic schema
            try:
                validated = request.response_schema.model_validate(mock_data)

            except ValidationError as exc:
                raise RuntimeError(
                    "Mock response does not satisfy the requested schema: "
                    f"{exc}"
                ) from exc

            # Convert validated model into JSON-compatible dictionary
            structured = validated.model_dump(mode="json")

            # Serialize structured response
            content = json.dumps(structured)

        else:

            # Plain-text mock response
            structured = None

            content = (
                f"[MOCK:{request.model or 'default'}] "
                f"Acknowledged: {request.prompt[:160]}"
            )

        # Calculate elapsed latency
        elapsed_ms = round(
            (time.perf_counter() - start) * 1000,
            2,
        )

        # Return normalized response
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
# SECTION 4: LOCAL OLLAMA PROVIDER
# ==========================================

class OllamaLLMProvider(BaseLLMProvider):

    # Provider identifier
    provider_name: str = "ollama"

    # Retryable HTTP status codes
    RETRYABLE_STATUS_CODES = {
        408,
        409,
        425,
        429,
        500,
        502,
        503,
        504,
    }

    # Initialize Ollama connection and retry configuration
    def __init__(
        self,
        base_url: str | None = None,
        default_model: str | None = None,
        timeout_seconds: float | None = None,
        max_retries: int | None = None,
    ) -> None:

        # Resolve Ollama base URL
        self.base_url = (
            base_url or settings.llm.ollama_base_url
        ).rstrip("/")

        # Resolve default model
        self.default_model = (
            default_model or settings.llm.default_ollama_model
        )

        # Resolve request timeout
        self.timeout_seconds = (
            settings.llm.timeout_seconds
            if timeout_seconds is None
            else timeout_seconds
        )

        # Resolve retry count
        self.max_retries = (
            settings.llm.max_retries
            if max_retries is None
            else max_retries
        )

        # Validate timeout configuration
        if self.timeout_seconds <= 0:
            raise ValueError(
                "Ollama timeout_seconds must be greater than zero."
            )

        # Validate retry configuration
        if self.max_retries < 0:
            raise ValueError(
                "Ollama max_retries cannot be negative."
            )

    # ==========================================
    # SECTION 5: REQUEST PAYLOAD CONSTRUCTION
    # ==========================================

    def generate(self, request: LLMRequest) -> LLMResponse:

        # Select model
        model_name = request.model or self.default_model

        # Build Ollama generation payload
        payload: dict[str, Any] = {
            "model": model_name,
            "prompt": request.prompt,
            "stream": False,
            "options": {
                "temperature": request.temperature,
                "num_predict": request.max_tokens,
            },
        }

        # Attach system prompt when supplied
        if request.system_prompt:
            payload["system"] = request.system_prompt

        # Apply structured output constraints
        if request.response_schema is not None:

            # Generate the actual JSON Schema from Pydantic
            json_schema = request.response_schema.model_json_schema()

            # Pass the schema directly to Ollama
            payload["format"] = json_schema

        else:

            # Use ordinary JSON mode only when no schema is requested
            payload["format"] = "json"

        # ==========================================
        # SECTION 6: HTTP REQUEST & RETRY HANDLING
        # ==========================================

        last_error: Exception | None = None

        for attempt in range(self.max_retries + 1):

            start = time.perf_counter()

            try:

                # Send synchronous request to Ollama
                with httpx.Client(
                    timeout=self.timeout_seconds
                ) as client:

                    response = client.post(
                        f"{self.base_url}/api/generate",
                        json=payload,
                    )

                    # Raise for HTTP errors
                    response.raise_for_status()

            # Handle HTTP status errors separately
            except httpx.HTTPStatusError as exc:

                status_code = exc.response.status_code

                # Do not retry permanent HTTP errors
                if status_code not in self.RETRYABLE_STATUS_CODES:

                    raise RuntimeError(
                        f"Ollama returned non-retryable "
                        f"HTTP status {status_code}."
                    ) from exc

                last_error = exc

            # Retry transient network and timeout failures
            except httpx.TransportError as exc:

                last_error = exc

            else:

                # HTTP request succeeded
                elapsed_ms = round(
                    (time.perf_counter() - start) * 1000,
                    2,
                )

                # Stop retry loop after successful HTTP response
                break

            # Log retry information
            logger.warning(
                f"Ollama request failed on attempt "
                f"{attempt + 1}/{self.max_retries + 1}: "
                f"{type(last_error).__name__}",
                extra={
                    "event_type": "llm_retry",
                    "agent_name": request.metadata.get("agent_name"),
                },
            )

            # Apply bounded retry backoff
            if attempt < self.max_retries:
                time.sleep(0.5 * (attempt + 1))

        else:

            # All HTTP attempts failed
            raise RuntimeError(
                f"Ollama request failed after "
                f"{self.max_retries + 1} attempts: "
                f"{last_error}"
            ) from last_error

        # ==========================================
        # SECTION 7: RESPONSE EXTRACTION
        # ==========================================

        # Parse Ollama HTTP response
        try:

            data = response.json()

        except ValueError as exc:

            raise RuntimeError(
                "Ollama returned an invalid HTTP JSON response."
            ) from exc

        # Validate response envelope
        if not isinstance(data, dict):

            raise RuntimeError(
                "Ollama returned an unexpected response structure."
            )

        # Check for Ollama-level generation errors
        if data.get("error"):

            raise RuntimeError(
                f"Ollama generation error: {data['error']}"
            )

        # Extract generated response text
        raw_text = data.get("response")

        if not isinstance(raw_text, str) or not raw_text.strip():

            raise RuntimeError(
                "Ollama returned an empty or invalid generated response."
            )

        # Extract token usage
        prompt_toks = int(
            data.get("prompt_eval_count") or 0
        )

        comp_toks = int(
            data.get("eval_count") or 0
        )

        # ==========================================
        # SECTION 8: STRUCTURED OUTPUT VALIDATION
        # ==========================================

        structured: dict[str, Any] | None = None

        if request.response_schema is not None:

            try:

                # Parse JSON and validate against the requested Pydantic model
                validated = request.response_schema.model_validate_json(
                    raw_text
                )

                # Convert validated model into JSON-compatible dictionary
                structured = validated.model_dump(mode="json")

                # Ensure the normalized output matches the declared response type
                if not isinstance(structured, dict):

                    raise TypeError(
                        "Structured response must produce a dictionary."
                    )

            except (ValidationError, ValueError, TypeError) as exc:

                # Validation failures are not transient HTTP failures.
                # Do not repeat the same generation request automatically.
                logger.error(
                    "Ollama structured response validation failed.",
                    extra={
                        "event_type": "llm_validation_error",
                        "agent_name": request.metadata.get("agent_name"),
                    },
                )

                raise RuntimeError(
                    f"Ollama response did not satisfy "
                    f"{request.response_schema.__name__}: {exc}"
                ) from exc

        # ==========================================
        # SECTION 9: NORMALIZED RESPONSE
        # ==========================================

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
