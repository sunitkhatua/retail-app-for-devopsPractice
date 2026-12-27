# ==========================================
# STAGE 1: Secure base image
# ==========================================

FROM python:3.12-alpine3.25 AS base

RUN apk upgrade --no-cache \
    && apk add --no-cache \
        librdkafka \
        libstdc++


# ==========================================
# STAGE 2: Build Python dependencies
# ==========================================

FROM base AS builder

RUN apk add --no-cache \
    build-base \
    librdkafka-dev \
    linux-headers

WORKDIR /build

COPY requirements.txt .

RUN python -m venv /opt/venv

ENV PATH="/opt/venv/bin:$PATH"

RUN python -m pip install --no-cache-dir -r requirements.txt


# ==========================================
# STAGE 3: Production runtime
# ==========================================

FROM base AS runtime

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY --from=builder /opt/venv /opt/venv

RUN python -m pip check

WORKDIR /app

COPY . .

RUN addgroup -S -g 10001 appgroup \
    && adduser -S -D -u 10001 -G appgroup appuser

USER 10001:10001

EXPOSE 8000

CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]