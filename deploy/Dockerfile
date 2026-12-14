FROM node:24-slim AS ui
WORKDIR /web
COPY web/package*.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

FROM python:3.12-slim AS packages
WORKDIR /app
RUN pip install --no-cache-dir uv==0.11.19
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --extra speakers --no-install-project
COPY src/ ./src/
RUN uv sync --frozen --no-dev --extra speakers

FROM python:3.12-slim
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    SIDEAR_SPEAKER_MODELS=/models HOME=/data
RUN mkdir /data && chown 10001:10001 /data
COPY --from=packages /app /app
COPY --from=ui /web/dist ./web/dist
COPY examples/math-glossary.json examples/
USER 10001:10001
EXPOSE 8765
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8765/api/health',timeout=2).close()"]
ENTRYPOINT ["sidear", "serve", "--host", "0.0.0.0", "--no-cli-sink", "--no-mcp"]
CMD ["--asr", "deepseek-diarized"]
