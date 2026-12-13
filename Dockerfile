FROM python:3.13-slim-bookworm AS build
ENV PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /build
RUN python -m venv /opt/venv
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY sql/anomaly_queries.sql ./sql/anomaly_queries.sql
RUN /opt/venv/bin/pip install --no-cache-dir .

FROM python:3.13-slim-bookworm
ENV PATH="/opt/venv/bin:$PATH" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PORT=8080 \
    SQLITE_PATH=/tmp/adops.sqlite3
RUN useradd --no-create-home --uid 10001 --shell /usr/sbin/nologin adops
COPY --from=build /opt/venv /opt/venv
USER 10001
EXPOSE 8080
CMD ["adops-poc", "serve", "--host", "0.0.0.0"]
