# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
# Import Path for cross-platform filesystem paths
from pathlib import Path
# Import Any for YAML dictionary payloads
from typing import Any

# Import yaml for reading non-secret configuration files
import yaml
# Import BaseModel and Field for validated config sections
from pydantic import BaseModel, Field
# Import BaseSettings and SettingsConfigDict for .env loading
from pydantic_settings import BaseSettings, SettingsConfigDict


# ==========================================
# SECTION 2: NESTED CONFIG SECTION MODELS
# ==========================================
# Define application and directory settings model
# Define application and directory settings model
class AppSection(BaseModel):
    # Service name used across logs and telemetry
    name: str = "dataops-ai"
    # Project root, resolved relative to the application working directory
    workspace_root: str = "."
    # Runtime log directory, resolved relative to the application working directory
    logs_dir: str = "logs"


# Define LLM inference, timeout, and retry settings model
class LLMSection(BaseModel):
    # Default LLM provider name (mock, ollama, groq, gemini)
    default_provider: str = "mock"
    # Default local Ollama model identifier
    default_ollama_model: str = "qwen2.5:3b"
    # Base URL for local Ollama daemon
    ollama_base_url: str = "http://127.0.0.1:11434"
    # Per-request timeout in seconds
    timeout_seconds: float = 30.0
    # Retry count for transient failures
    max_retries: int = 2


# Define LangGraph workflow thresholds model
class WorkflowSection(BaseModel):
    # Minimum confidence threshold for RCA acceptance
    min_rca_confidence: float = 0.70
    # Maximum re-investigation iterations allowed
    max_investigation_loops: int = 2


# ==========================================
# SECTION 3: ROOT SETTINGS & YAML LOADER
# ==========================================
# Define top-level settings combining environment variables and YAML config
class Settings(BaseSettings):
    # Load environment variables from .env without failing if absent
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Runtime environment name (dev, test, prod)
    app_env: str = Field(default="dev", alias="APP_ENV")
    # API server host address
    app_host: str = Field(default="127.0.0.1", alias="APP_HOST")
    # API server listening port
    app_port: int = Field(default=8000, alias="APP_PORT")
    # Root log level string
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    # Path to YAML configuration file
    app_config_path: str = Field(default="configs/app.yaml", alias="APP_CONFIG_PATH")

    # PostgreSQL connection URL for operational data and audit storage
    database_url: str | None = Field(default=None, alias="DATABASE_URL")
    # Shared secret used to authenticate Airflow failure webhooks
    airflow_webhook_secret: str | None = Field(
        default=None,
        alias="AIRFLOW_WEBHOOK_SECRET",
    )

    # Dedicated PostgreSQL connection URL for LangGraph checkpoints
    langgraph_checkpoint_database_url: str | None = Field(
        default=None,
        alias="LANGGRAPH_CHECKPOINT_DATABASE_URL",
    )

    # Active LLM provider override from environment
    llm_provider: str | None = Field(default=None, alias="LLM_PROVIDER")
    # Active LLM model override from environment
    llm_model: str | None = Field(default=None, alias="LLM_MODEL")
    # Optional cloud LLM API key loaded from environment only
    llm_api_key: str | None = Field(default=None, alias="LLM_API_KEY")
    # Local Ollama server URL override
    ollama_base_url: str | None = Field(default=None, alias="OLLAMA_BASE_URL")
    # Local Ollama model override
    ollama_model: str | None = Field(default=None, alias="OLLAMA_MODEL")

    # Nested application configuration section
    app: AppSection = Field(default_factory=AppSection)
    # Nested LLM configuration section
    llm: LLMSection = Field(default_factory=LLMSection)
    # Nested workflow configuration section
    workflow: WorkflowSection = Field(default_factory=WorkflowSection)

    # Load YAML overrides and apply environment overrides on top
    @classmethod
    def load(cls, config_path: str | None = None) -> "Settings":
        # Start with environment-populated Settings instance
        base = cls()
        # Resolve target YAML file path
        target_path = Path(config_path or base.app_config_path)
        # Read YAML data safely if the file exists
        yaml_data: dict[str, Any] = {}
        if target_path.exists():
            with target_path.open("r", encoding="utf-8") as fh:
                loaded = yaml.safe_load(fh)
                if isinstance(loaded, dict):
                    yaml_data = loaded

        # Merge YAML sections with explicit env overrides preserved
        app_cfg = AppSection(**{**base.app.model_dump(), **yaml_data.get("app", {})})
        llm_yaml = dict(yaml_data.get("llm", {}))
        if base.ollama_base_url:
            llm_yaml["ollama_base_url"] = base.ollama_base_url
        if base.ollama_model:
            llm_yaml["default_ollama_model"] = base.ollama_model
        llm_cfg = LLMSection(**{**base.llm.model_dump(), **llm_yaml})
        wf_cfg = WorkflowSection(**{**base.workflow.model_dump(), **yaml_data.get("workflow", {})})

        # Return fully constructed Settings object
        return cls(
            app_env=base.app_env,
            app_host=base.app_host,
            app_port=base.app_port,
            log_level=base.log_level,
            app_config_path=str(target_path),
            llm_provider=base.llm_provider or llm_cfg.default_provider,
            llm_model=base.llm_model or llm_cfg.default_ollama_model,
            llm_api_key=base.llm_api_key,
            ollama_base_url=llm_cfg.ollama_base_url,
            ollama_model=llm_cfg.default_ollama_model,
            app=app_cfg,
            llm=llm_cfg,
            workflow=wf_cfg,
            database_url=base.database_url,
            airflow_webhook_secret=base.airflow_webhook_secret,
            langgraph_checkpoint_database_url=base.langgraph_checkpoint_database_url,
        )


# Instantiate default settings singleton for application modules
settings = Settings.load()