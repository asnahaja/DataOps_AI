# ==========================================
# SECTION 1: BASE PYTHON RUNTIME IMAGE
# ==========================================
FROM python:3.11-slim

# Set predictable Python and workspace environment variables
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

# ==========================================
# SECTION 2: INSTALL PROJECT DEPENDENCIES
# ==========================================
COPY pyproject.toml README.md ./
COPY src ./src
COPY configs ./configs

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir . && \
    mkdir -p /app/data/raw /app/data/sandbox /app/data/warehouse /app/logs

# ==========================================
# SECTION 3: EXPOSE API & START UVICORN
# ==========================================
EXPOSE 8000

CMD ["uvicorn", "dataops_ai.api.main:app", "--host", "0.0.0.0", "--port", "8000"]