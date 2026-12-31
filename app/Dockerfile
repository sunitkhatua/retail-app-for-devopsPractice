# ==========================================
# STAGE 1: Secure base image
# ==========================================

FROM python:3.12-alpine3.25 AS base

RUN apk upgrade --no-cache \
    && apk add --no-cache librdkafka libstdc++


# ==========================================
# STAGE 2: Secure wheel builder
# ==========================================

FROM base AS builder

RUN apk add --no-cache \
    build-base \
    librdkafka-dev \
    linux-headers

WORKDIR /build

COPY requirements.lock.txt requirements-build.lock.txt ./

RUN python -m venv /opt/build-venv

# Install only verified binary build dependencies
RUN /opt/build-venv/bin/python -m pip install \
    --no-cache-dir \
    --require-hashes \
    --only-binary :all: \
    --index-url https://pypi.org/simple \
    -r requirements-build.lock.txt

# Allow source compilation only for Kafka and PyMongo.
# Their source distributions must match the approved hashes.
RUN /opt/build-venv/bin/python -m pip wheel \
    --no-cache-dir \
    --require-hashes \
    --only-binary :all: \
    --no-binary confluent-kafka,pymongo \
    --no-build-isolation \
    --no-deps \
    --index-url https://pypi.org/simple \
    --wheel-dir /wheels \
    -r requirements.lock.txt

# Generate SHA256 hashes for the completed wheels
RUN set -eu; \
    for wheel in /wheels/*.whl; do \
        test -f "$wheel"; \
        filename="${wheel##*/}"; \
        package="${filename%%-*}"; \
        remainder="${filename#*-}"; \
        version="${remainder%%-*}"; \
        digest="$(sha256sum "$wheel")"; \
        digest="${digest%% *}"; \
        printf '%s==%s --hash=sha256:%s\n' \
            "$package" "$version" "$digest"; \
    done > /wheels/requirements-wheelhouse.lock.txt; \
    test -s /wheels/requirements-wheelhouse.lock.txt

# Create a clean runtime environment
RUN python -m venv /opt/venv

# Install only verified wheels from the local wheelhouse
RUN /opt/venv/bin/python -m pip install \
    --no-cache-dir \
    --no-index \
    --find-links /wheels \
    --require-hashes \
    --only-binary :all: \
    --no-deps \
    -r /wheels/requirements-wheelhouse.lock.txt \
    && /opt/venv/bin/python -m pip check


# ==========================================
# STAGE 3: Production runtime
# ==========================================

FROM base AS runtime

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY --from=builder /opt/venv /opt/venv

WORKDIR /app

COPY . .

RUN addgroup -S -g 10001 appgroup \
    && adduser -S -D -u 10001 -G appgroup appuser

USER 10001:10001

EXPOSE 8000


CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
