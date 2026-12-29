ARG SDK_GO_VERSION=v0.0.1-dev.32

FROM ghcr.io/astral-sh/uv:0.13.1@sha256:4a1f3666816dafadd20ceb71eac9a7d56d7ef30279f7d64048519ab901ada336 AS uv
FROM node:24.22.3-bookworm-slim@sha256:873f586f3794f52281bd039bf02c048a0be08fde619338f9941bad1eb6b34530 AS node24
FROM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS golang-bookworm

FROM --platform=$BUILDPLATFORM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS build-go-std
RUN GODEBUG=installgoroot=all CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go install -trimpath -pkgdir=/out/pkg/linux_amd64 std \
 && GODEBUG=installgoroot=all CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go install -trimpath -pkgdir=/out/pkg/linux_arm64 std

FROM build-go-std AS build-go
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/holon-mcp-runtime ./cmd/holon-mcp-runtime

FROM build-go-std AS warm-go
ARG TARGETARCH
ARG SDK_GO_VERSION
RUN mkdir -p /tmp/warm \
 && printf 'module warm\ngo 1.27.0\n' > /tmp/warm/go.mod \
 && (cd /tmp/warm && export GOMODCACHE=/out/go-cache/mod GODEBUG=installgoroot=all CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH \
     && GOCACHE=/tmp/warm-cache go get github.com/holon-sh/sdk-go@$SDK_GO_VERSION \
     && GOCACHE=/out/go-cache/build go build -buildvcs=false -trimpath -pkgdir=/out/pkg/linux_$TARGETARCH github.com/holon-sh/sdk-go github.com/holon-sh/sdk-go/files) \
 && find /out/go-cache/mod/cache/download -type f ! \( -name '*.info' -o -name '*.mod' -o -name '*.ziphash' \) -delete \
 && rm -rf /tmp/warm /tmp/warm-cache /out/go-cache/mod/cache/download/sumdb /out/go-cache/build/README /out/go-cache/build/trim.txt \
 && find /out/go-cache/build -type d -empty -delete \
 && chmod -R a+rX /out/go-cache

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS os-base
RUN DEBIAN_FRONTEND=noninteractive apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      ca-certificates libatomic1 netbase tini tzdata \
 && groupadd --gid 10001 holon \
 && useradd --uid 10001 --gid 10001 --no-log-init --home-dir /app --no-create-home --shell /sbin/nologin holon \
 && install -d -o 10001 -g 10001 -m 0755 /app \
 && rm -rf /var/lib/apt/lists/* /var/log/apt /var/log/dpkg.log /var/cache/ldconfig/aux-cache /etc/*-
WORKDIR /app

FROM os-base AS runtime-go
ENV HOME=/app TMPDIR=/tmp PATH=/usr/local/bin:/usr/bin:/bin
WORKDIR /app
USER 10001:10001
ENTRYPOINT ["/usr/bin/tini-static", "-s", "-g", "--"]

FROM os-base AS runtime-node24
COPY --from=node24 /usr/local/bin/node /usr/local/bin/node
ENV HOME=/app TMPDIR=/tmp NODE_ENV=production PATH=/app/node_modules/.bin:/usr/local/bin:/usr/bin:/bin
USER 10001:10001
ENTRYPOINT ["/usr/bin/tini-static", "-s", "-g", "--"]

FROM os-base AS runtime-python
ARG PYTHON_VERSION=3.14
RUN --mount=from=uv,source=/uv,target=/uv \
    UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_PYTHON_BIN_DIR=/usr/local/bin \
    PYC_INVALIDATION_MODE=CHECKED_HASH \
    /uv python install --compile-bytecode "${PYTHON_VERSION}" \
 && ln -sf "/usr/local/bin/python${PYTHON_VERSION}" /usr/local/bin/python3 \
 && ln -sf "/usr/local/bin/python${PYTHON_VERSION}" /usr/local/bin/python \
 && chmod -R a+rX /opt/python \
 && rm -rf /root/.cache /tmp/*
ENV HOME=/app TMPDIR=/tmp PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYC_INVALIDATION_MODE=CHECKED_HASH \
    PATH=/app/.venv/bin:/usr/local/bin:/usr/bin:/bin
USER 10001:10001
ENTRYPOINT ["/usr/bin/tini-static", "-s", "-g", "--"]

FROM os-base AS dev-node-base
RUN install -d -o 10001 -g 10001 -m 0755 /app/home /app/tmp /app/cache /app/.cache
COPY --from=node24 /usr/local/bin/node /usr/local/bin/node
COPY --from=node24 /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/npm
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
 && npm_config_cache=/tmp/.npm npm_config_audit=false npm_config_fund=false npm_config_update_notifier=false \
    npm install -g pnpm@10.34.9 \
 && rm -rf /root/.npm /root/.cache /tmp/.npm /tmp/node-compile-cache /tmp/*

FROM dev-node-base AS dev-py-node
COPY --from=uv /uv /uvx /usr/local/bin/
RUN UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_PYTHON_BIN_DIR=/usr/local/bin \
    PYC_INVALIDATION_MODE=CHECKED_HASH \
    uv python install --compile-bytecode 3.13 3.14 3.15 \
 && ln -sf /usr/local/bin/python3.14 /usr/local/bin/python3 \
 && ln -sf /usr/local/bin/python3.14 /usr/local/bin/python \
 && for v in 3.13 3.14 3.15; do \
      mkdir -p "/opt/holon/py/${v}" \
      && ln -sf "/usr/local/bin/python${v}" "/opt/holon/py/${v}/python3" \
      && ln -sf "/usr/local/bin/python${v}" "/opt/holon/py/${v}/python${v}"; \
    done \
 && PYC_INVALIDATION_MODE=CHECKED_HASH uv venv /opt/holon/tools/mypy --python /usr/local/bin/python3.14 \
 && PYC_INVALIDATION_MODE=CHECKED_HASH uv pip install --python /opt/holon/tools/mypy/bin/python --compile-bytecode mypy==2.5.0 \
 && ln -s /opt/holon/tools/mypy/bin/mypy /usr/local/bin/mypy \
 && chmod -R a+rX /opt/python /opt/holon \
 && rm -rf /root/.cache /tmp/*
COPY --from=build-go /out/holon-mcp-runtime /holon-mcp-runtime
ENV HOLON_ROOT=/app \
    HOME=/app/home \
    TMPDIR=/app/tmp \
    NODE_COMPILE_CACHE=/app/.cache/node-compile-cache \
    UV_CACHE_DIR=/app/cache/uv \
    UV_PYTHON_PREFERENCE=only-system \
    UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    PYC_INVALIDATION_MODE=CHECKED_HASH \
    UV_LINK_MODE=copy \
    npm_config_cache=/app/cache/npm \
    npm_config_store_dir=/app/cache/pnpm \
    npm_config_audit=false \
    npm_config_fund=false \
    npm_config_update_notifier=false \
    PATH=/opt/holon/py/3.14:/opt/holon/py/3.13:/opt/holon/py/3.15:/usr/local/bin:/usr/bin:/bin
RUN --mount=type=tmpfs,target=/app/cache --mount=type=tmpfs,target=/app/.cache --mount=type=tmpfs,target=/app/tmp \
    ln -s /holon-mcp-runtime /holon-runtime \
 && node --version \
 && case "$(node -p 'require("node:module").getCompileCacheDir()')" in /app/.cache/node-compile-cache/*) ;; *) exit 1 ;; esac \
 && npm --version \
 && pnpm --version \
 && uv --version \
 && python3.13 --version \
 && python3.14 --version \
 && python3.15 --version \
 && test "$(python3 --version)" = "$(python3.14 --version)" \
 && test "$(python --version)" = "$(python3.14 --version)" \
 && test "$(uv python find --show-version | cut -d. -f1-2)" = "3.14" \
 && mypy --version \
 && test -d /app/home \
 && test -d /app/tmp \
 && test -d /app/cache \
 && test -x /holon-mcp-runtime \
 && test -x /holon-runtime \
 && ! command -v yarn \
 && ! command -v yarnpkg \
 && ! command -v corepack \
 && ! command -v fnm
USER 10001:10001
ENTRYPOINT ["/usr/bin/tini-static", "-s", "--", "/holon-mcp-runtime"]

FROM dev-node-base AS dev-go
ARG SDK_GO_VERSION
COPY --from=golang-bookworm /usr/local/go /usr/local/go
COPY --from=build-go-std /out/pkg /usr/local/go/pkg
COPY --from=warm-go /out/go-cache /opt/holon/go-cache
COPY --from=build-go /out/holon-mcp-runtime /holon-mcp-runtime
ENV HOLON_ROOT=/app \
    HOME=/app/home \
    TMPDIR=/app/tmp \
    NODE_COMPILE_CACHE=/app/.cache/node-compile-cache \
    GOPATH=/app/cache/go \
    GOMODCACHE=/app/cache/go/pkg/mod \
    GOCACHE=/app/cache/go-build \
    GOTMPDIR=/app/tmp \
    CGO_ENABLED=0 \
    GODEBUG=installgoroot=all \
    HOLON_GO_SEED=/opt/holon/go-cache \
    npm_config_cache=/app/cache/npm \
    npm_config_store_dir=/app/cache/pnpm \
    npm_config_audit=false \
    npm_config_fund=false \
    npm_config_update_notifier=false \
    PATH=/usr/local/go/bin:/usr/local/bin:/usr/bin:/bin
RUN --mount=type=tmpfs,target=/app/cache --mount=type=tmpfs,target=/app/.cache --mount=type=tmpfs,target=/app/tmp \
    ln -s /holon-mcp-runtime /holon-runtime \
 && test "$(GOARCH=amd64 go list -trimpath -f '{{.Stale}}' std | sort -u)" = false \
 && test "$(GOARCH=arm64 go list -trimpath -f '{{.Stale}}' std | sort -u)" = false \
 && rm -rf "$GOMODCACHE" "$GOCACHE" \
 && mkdir -p /app/tmp/check "$(dirname "$GOMODCACHE")" \
 && cp -a "$HOLON_GO_SEED/mod" "$GOMODCACHE" \
 && cp -r "$HOLON_GO_SEED/build" "$GOCACHE" \
 && printf 'module check\ngo 1.27.0\nrequire github.com/holon-sh/sdk-go %s\n' "$SDK_GO_VERSION" > /app/tmp/check/go.mod \
 && (cd /app/tmp/check && if ! GOPROXY=off GOSUMDB=off go build -v -mod=mod -buildvcs=false -trimpath github.com/holon-sh/sdk-go github.com/holon-sh/sdk-go/files >/app/tmp/check.out 2>&1 || grep -qv '^go: ' /app/tmp/check.out; then cat /app/tmp/check.out >&2; exit 1; fi) \
 && node --version \
 && case "$(node -p 'require("node:module").getCompileCacheDir()')" in /app/.cache/node-compile-cache/*) ;; *) exit 1 ;; esac \
 && npm --version \
 && pnpm --version \
 && test -d /app/home \
 && test -d /app/tmp \
 && test -d /app/cache \
 && test -x /holon-mcp-runtime \
 && test -x /holon-runtime \
 && ! command -v python3 \
 && ! test -d /opt/python \
 && ! command -v yarn \
 && ! command -v yarnpkg \
 && ! command -v corepack \
 && ! command -v fnm
USER 10001:10001
ENTRYPOINT ["/usr/bin/tini-static", "-s", "--", "/holon-mcp-runtime"]
