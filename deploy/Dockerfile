# One image for every role: controller, broker, gateway (+ the built web UI).
# Build from the repo root:  docker compose -f deploy/docker-compose.yml build

# ---- web UI build ------------------------------------------------------------
FROM node:20-alpine AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

# ---- python runtime -----------------------------------------------------------
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY pyproject.toml ./
COPY eventlog/ eventlog/
COPY gateway/ gateway/
COPY deploy/ deploy/
RUN pip install --no-cache-dir grpcio grpcio-tools protobuf pysyncobj typer fastapi "uvicorn[standard]" docker \
 && python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. --pyi_out=. eventlog/proto/eventlog.proto
COPY --from=web /web/dist web/dist
ENV EVENTLOG_CLUSTER=/app/deploy/cluster.docker.json
ENTRYPOINT ["python", "-m", "eventlog.cli.main"]
