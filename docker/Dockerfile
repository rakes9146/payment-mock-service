FROM python:3.12-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 MOCK_HOME=/app
WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install .

COPY config ./config
COPY contracts ./contracts
COPY db ./db

RUN useradd --system --uid 10001 --no-create-home mock && chown -R mock /app
USER mock

ENTRYPOINT ["payment-mock"]
CMD ["run"]
