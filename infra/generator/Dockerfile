FROM python:3.12-slim

RUN pip install --no-cache-dir duckdb==1.4.1 && \
    python -c "import duckdb; duckdb.sql('INSTALL tpcds')"
COPY scripts/generate_tpcds.py /app/generate_tpcds.py
ENTRYPOINT ["python", "/app/generate_tpcds.py"]

