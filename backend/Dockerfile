FROM node:26-alpine AS frontend-build

WORKDIR /app/frontend

COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci

COPY frontend/input.css ./
COPY backend/src/librarysync/templates /app/backend/src/librarysync/templates
COPY backend/src/librarysync/static/*.js /app/backend/src/librarysync/static/

RUN npm run build

FROM ghcr.io/astral-sh/uv:0.14.0 AS uv

FROM python:3.15-slim AS builder

COPY --from=uv /uv /bin/uv

# Some locked dependencies (e.g. regex and httptools) do not ship CPython
# 3.15 wheels yet. Compile them in the builder, not in the runtime image.
RUN apt-get update && \
    apt-get install -y --no-install-recommends gcc libc6-dev && \
    rm -rf /var/lib/apt/lists/*

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/app/.venv

WORKDIR /src

# Install the locked third-party dependencies first so this layer is reused
# until uv.lock or a pyproject.toml changes.
COPY pyproject.toml uv.lock ./
COPY backend/pyproject.toml backend/pyproject.toml
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-workspace --package librarysync

COPY backend/src backend/src
COPY --from=frontend-build /app/backend/src/librarysync/static/styles.css backend/src/librarysync/static/styles.css
COPY --from=frontend-build /app/backend/src/librarysync/static/chart.min.js backend/src/librarysync/static/chart.min.js
COPY --from=frontend-build /app/backend/src/librarysync/static/chart.umd.min.js.map backend/src/librarysync/static/chart.umd.min.js.map

# Install librarysync itself as a regular (non-editable) package so the
# runtime stage only needs the virtualenv.
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable --package librarysync && \
    /app/.venv/bin/python -c 'import sys; print(sys.version); sys.exit(sys.version_info[:2] != (3, 15))'

FROM python:3.15-slim

# Apply the runtime fixes for CVE-2026-85091 (zlib1g) and CVE-2026-124851 (libzstd1).
RUN apt-get -o APT::Update::Error-Mode=any update && \
    apt-get install -y --no-install-recommends --no-remove --only-upgrade -t trixie-security zlib1g libzstd1 && \
    dpkg --compare-versions "$(dpkg-query -W -f='${Version}' zlib1g)" ge '1:1.3.dfsg+really1.3.1-1+deb13u1' && \
    dpkg --compare-versions "$(dpkg-query -W -f='${Version}' libzstd1)" ge '1.5.7+dfsg-1+deb13u1' && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    VIRTUAL_ENV=/app/.venv \
    PATH="/app/.venv/bin:$PATH"

# Dependencies are already installed in the builder. Drop the base image's
# unused installer and its bundled copy, including vulnerable vendored libraries.
RUN site="$(/usr/local/bin/python -c 'import sysconfig; print(sysconfig.get_path("purelib"))')" && \
    test -d "$site/pip" && \
    rm -rf "$site/pip" "$site"/pip-*.dist-info /usr/local/bin/pip /usr/local/bin/pip3 /usr/local/bin/pip3.15 && \
    /usr/local/bin/python -c "import pathlib, ensurepip, shutil; shutil.rmtree(pathlib.Path(ensurepip.__file__).parent)"

RUN groupadd --system --gid 10001 app && \
    useradd --system -K SYS_UID_MAX=10001 --uid 10001 --gid app --create-home --home-dir /home/app app

COPY --from=builder /app/.venv /app/.venv

USER app

EXPOSE 8000

# No HEALTHCHECK: the same image runs the API (uvicorn on :8000) and the
# worker (`python -m librarysync.worker`, no HTTP listener), so a single
# image-level check cannot be correct for both. docker-compose.yml defines
# role-specific health checks instead.

CMD ["uvicorn", "librarysync.main:app", "--host", "0.0.0.0", "--port", "8000"]
