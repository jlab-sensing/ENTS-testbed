# Production Deployment

In production, pre-built server and client container images are published to
GitHub Container Registry (GHCR) by CI on pushes to `main` and release tags:

- `ghcr.io/jlab-sensing/ents-testbed-server:latest`
- `ghcr.io/jlab-sensing/ents-testbed-client:latest`

Production hosts pull these images directly without needing local source builds.

## Architecture Topology

- **Central Server Host**: Runs `rabbitmq` (persistent message/stream storage)
  and `ghcr.io/jlab-sensing/ents-testbed-server` behind a TLS reverse proxy
  (Nginx, Caddy, or Traefik).
- **Hardware Bench Hosts (1 or more)**: Run
  `ghcr.io/jlab-sensing/ents-testbed-client` with `udev` device symlinks wired to
  physical ENTS boards, connecting outbound to RabbitMQ (`amqp://` over WireGuard
  VPN or `amqps://` over TLS).

If packages are private on GHCR, authenticate first on each host:

```bash
echo "$GHCR_TOKEN" | docker login ghcr.io -u <github-user> --password-stdin
```

## 1. Central Server + RabbitMQ Setup

Create `/opt/ents-testbed/server/.env`:

```ini
RABBITMQ_DEFAULT_USER=ents_prod
RABBITMQ_DEFAULT_PASS=replace-with-strong-rabbitmq-password
ENTS_TESTBED_RABBITMQ_URL=amqp://ents_prod:replace-with-strong-rabbitmq-password@rabbitmq:5672/
ENTS_TESTBED_SERVER_PORT=8000
ENTS_TESTBED_DEFAULT_TIMEOUT_SECONDS=5.0
ENTS_TESTBED_API_TOKEN=replace-with-strong-http-bearer-token
ENTS_TESTBED_LOG_LEVEL=INFO
ENTS_TESTBED_IMAGE_TAG=latest
```

Create `/opt/ents-testbed/server/docker-compose.yml`:

```yaml
services:
  rabbitmq:
    image: rabbitmq:4-management-alpine
    restart: unless-stopped
    ports:
      # Restrict 5672 to private/VPN interface in production or terminate TLS.
      - "5672:5672"
    environment:
      RABBITMQ_DEFAULT_USER: "${RABBITMQ_DEFAULT_USER}"
      RABBITMQ_DEFAULT_PASS: "${RABBITMQ_DEFAULT_PASS}"
    volumes:
      - rabbitmq-data:/var/lib/rabbitmq
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "-q", "ping"]
      interval: 10s
      timeout: 5s
      retries: 6
      start_period: 10s

  server:
    image: ghcr.io/jlab-sensing/ents-testbed-server:${ENTS_TESTBED_IMAGE_TAG:-latest}
    restart: unless-stopped
    depends_on:
      rabbitmq:
        condition: service_healthy
    ports:
      - "127.0.0.1:${ENTS_TESTBED_SERVER_PORT:-8000}:8000"
    env_file:
      - .env

volumes:
  rabbitmq-data:
```

Start the server and RabbitMQ stack:

```bash
docker compose pull
docker compose up -d
```

Place an HTTPS reverse proxy (Nginx/Caddy) in front of `127.0.0.1:8000` with
buffering disabled (`proxy_buffering off;` in Nginx) so SSE and plain-text HTTP
`POST` responses stream in real time without proxy stalls.

## 2. Client Bench Setup

Before deploying the client container, configure persistent `/dev/ents-stm32`
and `/dev/ents-esp32` symlinks as described in {doc}`udev`.

Create `/opt/ents-testbed/client/.env`:

```ini
ENTS_TESTBED_RABBITMQ_URL=amqp://ents_prod:replace-with-strong-rabbitmq-password@testbed-mq.internal:5672/
ENTS_TESTBED_CLIENT_ID=ents-bench-v3-01
ENTS_TESTBED_HARDWARE_VERSION=3.0.0
ENTS_TESTBED_STM32_PORT=/dev/ents-stm32
ENTS_TESTBED_ESP32_PORT=/dev/ents-esp32
ENTS_TESTBED_LOG_LEVEL=INFO
ENTS_TESTBED_IMAGE_TAG=latest
```

Create `/opt/ents-testbed/client/docker-compose.yml`:

```yaml
services:
  client:
    image: ghcr.io/jlab-sensing/ents-testbed-client:${ENTS_TESTBED_IMAGE_TAG:-latest}
    restart: unless-stopped
    env_file:
      - .env
    device_cgroup_rules:
      - "c 166:* rmw"
      - "c 188:* rmw"
      - "c 189:* rmw"
    volumes:
      - /dev:/dev
      # Optional: mount custom config directory with flash_commands.yaml
      # - ./config:/app/config:ro
```

Start the hardware bench runner:

```bash
docker compose pull
docker compose up -d
docker compose logs -f client
```

Verify that the bench registered in RabbitMQ by calling the server API:

```bash
curl -H "Authorization: Bearer $ENTS_TESTBED_API_TOKEN" \
  https://testbed.example.org/api/v1/clients
```

## 3. Single-Host All-in-One Production Compose

To deploy RabbitMQ, the server frontend, and a colocated bench client on a
single host using GHCR images, use the repository's
`docker-compose.production.yml`:

```bash
docker compose -f docker-compose.production.yml pull
docker compose -f docker-compose.production.yml up -d
```

## 4. Upgrading Images

Pin `ENTS_TESTBED_IMAGE_TAG` to a release tag (such as `0.2.0`) or `latest`,
then pull and recreate containers cleanly:

```bash
docker compose pull
docker compose up -d
```
