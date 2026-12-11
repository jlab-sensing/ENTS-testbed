FROM python:3.13-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN groupadd --system app && useradd --system --gid app --home /app app

COPY pyproject.toml README.md LICENSE ./
COPY config/flash_commands.yaml ./config/flash_commands.yaml
COPY src ./src

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir ".[server]"

ENV ENTS_TESTBED_SERVER_HOST=0.0.0.0 \
    ENTS_TESTBED_SERVER_PORT=8000 \
    ENTS_TESTBED_RABBITMQ_URL=amqp://testbed:testbed@rabbitmq:5672/

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health')"]

USER app

ENTRYPOINT ["ents-testbed-server"]
