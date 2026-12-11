# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
# Import json for structured log serialization
import json
# Import logging for standard Python logger configuration
import logging
# Import re for masking sensitive key/token patterns
import re
# Import datetime and timezone for ISO-8601 timestamps
from datetime import datetime, timezone
# Import Path for log directory handling
from pathlib import Path
# Import Any for arbitrary structured log fields
from typing import Any

# Import validated application settings
from dataops_ai.core.config import settings


# ==========================================
# SECTION 2: SECRET REDACTION HELPERS
# ==========================================
# Define regex pattern matching common secret keys and bearer tokens
_SECRET_PATTERN = re.compile(
    r"(?i)(api[_-]?key|secret|token|password|authorization)\s*[:=]\s*['\"]?[^\s,'\"]+"
)


# Mask sensitive values inside strings, dicts, or lists before logging
def sanitize_value(value: Any) -> Any:
    # Redact matched key-value secrets in text strings
    if isinstance(value, str):
        return _SECRET_PATTERN.sub(r"\1=***REDACTED***", value)
    # Recursively sanitize dictionary entries
    if isinstance(value, dict):
        return {k: sanitize_value(v) for k, v in value.items()}
    # Recursively sanitize list items
    if isinstance(value, list):
        return [sanitize_value(item) for item in value]
    # Return non-sensitive primitives unchanged
    return value


# ==========================================
# SECTION 3: JSON FORMATTER & LOGGER SETUP
# ==========================================
# Format log records as sanitized single-line JSON entries
class JsonLogFormatter(logging.Formatter):
    # Convert a LogRecord into a structured JSON string
    def format(self, record: logging.LogRecord) -> str:
        # Build base structured payload with timestamp and service metadata
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "service": settings.app.name,
            "logger": record.name,
            "event_type": getattr(record, "event_type", "log"),
            "incident_id": getattr(record, "incident_id", None),
            "workflow_id": getattr(record, "workflow_id", None),
            "agent_name": getattr(record, "agent_name", None),
            "node_name": getattr(record, "node_name", None),
            "message": sanitize_value(record.getMessage()),
        }
        # Include extra context dictionary if attached to the log record
        extra_context = getattr(record, "context", None)
        if extra_context is not None:
            payload["context"] = sanitize_value(extra_context)
        # Attach sanitized exception details when an exception is present
        if record.exc_info:
            payload["exception"] = sanitize_value(self.formatException(record.exc_info))
        # Serialize final dictionary to a single JSON line
        return json.dumps(payload, default=str)


# Configure root and package loggers with console and file handlers
def configure_logging(log_level: str | None = None) -> None:
    # Resolve effective log level from argument or settings
    level_name = (log_level or settings.log_level or "INFO").upper()
    level_value = getattr(logging, level_name, logging.INFO)

    # Ensure log directory exists on disk
    log_dir = Path(settings.app.logs_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"{settings.app.name}.jsonl"

    # Create shared JSON formatter instance
    formatter = JsonLogFormatter()

    # Create console stream handler
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    # Create append JSONL file handler in UTF-8
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)

    # Configure root logger cleanly without duplicate handlers
    root_logger = logging.getLogger()
    root_logger.setLevel(level_value)
    root_logger.handlers.clear()
    root_logger.addHandler(console_handler)
    root_logger.addHandler(file_handler)


# Return a module-level logger instance
def get_logger(name: str) -> logging.Logger:
    # Retrieve named logger from standard logging registry
    return logging.getLogger(name)