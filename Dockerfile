FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY configs ./configs
COPY migrations ./migrations
COPY alembic.ini ./

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir . && \
    mkdir -p /app/data/raw /app/data/sandbox /app/data/warehouse /app/logs

EXPOSE 8000

CMD ["uvicorn", "dataops_ai.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
