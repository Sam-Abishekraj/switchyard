FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir .
COPY docker/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh \
    && useradd --create-home --uid 10001 --shell /bin/sh switchyard \
    && mkdir -p /data \
    && chown switchyard:switchyard /data

EXPOSE 8000
ENTRYPOINT ["/entrypoint.sh"]
