FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    API_DUCKDB_EXTENSIONS=/opt/duckdb-extensions

RUN pip install --no-cache-dir uv==0.9.9
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --group serve --no-install-project --no-cache

# DuckDB extensions are installed now, so the running API downloads no code. iceberg needs avro,
# which it would otherwise try to fetch at startup into a folder the API cannot write.
RUN python -c "import duckdb; duckdb.connect(config={'extension_directory': '/opt/duckdb-extensions'}).execute('INSTALL iceberg; INSTALL avro; INSTALL httpfs; INSTALL icu')" \
    && chmod -R a+rX /opt/duckdb-extensions

COPY serve ./serve

# Not root: the API is meant to face the internet.
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin api
USER 10001
EXPOSE 8090
CMD ["uvicorn", "serve.app:app", "--host", "0.0.0.0", "--port", "8090", "--workers", "1"]
