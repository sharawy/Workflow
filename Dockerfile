# Stage 1 — build dependencies
FROM python:3.10-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    POETRY_VERSION=1.8.3 \
    POETRY_NO_INTERACTION=1 \
    POETRY_VIRTUALENVS_CREATE=false

RUN pip install --no-cache-dir "poetry==$POETRY_VERSION" poetry-plugin-export

WORKDIR /app
COPY pyproject.toml poetry.lock* ./
RUN poetry export -f requirements.txt --without-hashes --only main -o requirements.txt && \
    pip install --no-cache-dir --ignore-installed --prefix=/install -r requirements.txt

# Stage 2 — lean runtime image
FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY --from=builder /install /usr/local

RUN addgroup --system app && adduser --system --ingroup app app
COPY --chown=app:app . .
RUN chown app:app /app && mkdir -p /app/staticfiles && chown app:app /app/staticfiles

USER app

EXPOSE 8000
