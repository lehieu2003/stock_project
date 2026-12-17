# Runtime for the document pipeline (rag-* CLI commands), the HTTP API and the MCP server.
# Only dependencies are baked in; the project source is bind-mounted at /opt/stock_project,
# like the Spark and Airflow services, so code changes need no rebuild.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/opt/stock_project/src \
    EMBEDDING_CACHE_DIR=/models \
    HOME=/tmp

WORKDIR /opt/stock_project
COPY requirements.txt requirements-rag.txt /tmp/requirements/
# Runs as Airflow's uid/gid (50000:0) so files it writes in the shared bind mount
# (raw filings, the DuckDB warehouse) stay writable by Airflow and vice versa.
RUN pip install -r /tmp/requirements/requirements-rag.txt \
    && mkdir -p /models \
    && chgrp 0 /models \
    && chmod 0775 /models

USER 50000:0
EXPOSE 8000 8001
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=8)"
CMD ["uvicorn", "stock_project.serving.api:app", "--host", "0.0.0.0", "--port", "8000"]
