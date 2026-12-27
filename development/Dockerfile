# syntax=docker/dockerfile:1.10

FROM ghcr.io/astral-sh/uv:0.13.1@sha256:4a1f3666816dafadd20ceb71eac9a7d56d7ef30279f7d64048519ab901ada336 AS uv

FROM node:24.22.3-bookworm-slim@sha256:873f586f3794f52281bd039bf02c048a0be08fde619338f9941bad1eb6b34530 AS node-src

# Shared base OS layer for all production images (Go, Node, Python) and the development image.
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS runtime-os
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    ca-certificates libatomic1 netbase tini tzdata \
 && rm -rf /var/lib/apt/lists/* /var/log/* /var/cache/* /var/lib/dpkg/status-old \
 && mkdir -p /app /tmp && chown 10001:10001 /app && chmod 1777 /tmp

# Production Node 24.22.3 runtime addon (binary only).
FROM scratch AS addon-node
COPY --from=node-src /usr/local/bin/node /usr/local/bin/node

# Production CPython 3.13.16 addon installed directly at /opt/holon/python so internal symlinks match the final container.
FROM runtime-os AS addon-python-prep
RUN --mount=from=uv,source=/uv,target=/uv \
    UV_PYTHON_INSTALL_DIR=/opt/holon/python UV_PYTHON_BIN_DIR=/usr/local/bin /uv python install 3.13.16 \
 && rm -rf /opt/holon/python/.lock /opt/holon/python/.temp /opt/holon/python/.gitignore /root/.cache \
 && pybin="$(readlink -f /usr/local/bin/python3.13)" \
 && ln -sfn "$pybin" /usr/local/bin/python3 \
 && ln -sfn "$pybin" /usr/local/bin/python \
 && chmod -R a+rX /opt/holon/python \
 && mkdir -p /py-out/opt/holon /py-out/usr/local/bin \
 && chmod 0755 /py-out /py-out/opt /py-out/opt/holon /py-out/usr /py-out/usr/local /py-out/usr/local/bin \
 && cp -a /opt/holon/python /py-out/opt/holon/python \
 && cp -a /usr/local/bin/python /usr/local/bin/python3 /usr/local/bin/python3.13 /py-out/usr/local/bin/

FROM --platform=$BUILDPLATFORM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
ARG TARGETARCH
# The standard library, compiled as for a Go app. Of the flags of that build, only -trimpath matters to the compiler.
RUN GODEBUG=installgoroot=all CGO_ENABLED=0 GOARCH=$TARGETARCH go install -trimpath -pkgdir=/out/pkg/linux_$TARGETARCH std
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY host host
COPY development development
# The supervisor names the images it freezes after what builds them: its own code, and the tools this file pins.
RUN builder=$(find go.* cmd host development -type f ! -name '*_test.go' | sort | xargs cat | sha256sum | cut -c1-64) \
 && CGO_ENABLED=0 GOARCH=$TARGETARCH go build -buildvcs=false -trimpath -ldflags="-s -w -X github.com/holon-sh/runtime/host.builder=$builder" -o /out/holon-mcp-runtime ./cmd/holon-mcp-runtime

# Pack deterministic pre-compressed zstd OCI base layers embedded inside the development image.
FROM --platform=$BUILDPLATFORM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS bases-pack
ARG TARGETARCH
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends zstd \
 && rm -rf /var/lib/apt/lists/*
RUN --mount=from=runtime-os,source=/,target=/src/os,ro \
    --mount=from=addon-node,source=/,target=/src/node,ro \
    --mount=from=addon-python-prep,source=/py-out,target=/src/python,ro \
    bash -euo pipefail -c ' \
      mkdir -p /out/bases/blobs/sha256; \
      pack() { \
        local name=$1 dir=$2; \
        rm -f /tmp/fifo /tmp/diffid; \
        mkfifo /tmp/fifo; \
        sha256sum < /tmp/fifo | cut -d" " -f1 > /tmp/diffid & \
        local pid=$!; \
        tar -C "$dir" --sort=name --mtime="UTC 1970-01-01" --numeric-owner --format=pax \
          --pax-option=exthdr.name=%d/PaxHeaders/%f,delete=atime,delete=ctime \
          --exclude="./dev/*" --exclude="./proc/*" --exclude="./sys/*" --exclude="./tmp/*" \
          -cf - . \
        | tee /tmp/fifo \
        | zstd -q -T1 -o /tmp/layer.zst; \
        wait "$pid"; \
        local diffid digest size; \
        diffid=$(cat /tmp/diffid); \
        digest=$(sha256sum /tmp/layer.zst | cut -d" " -f1); \
        size=$(stat -c%s /tmp/layer.zst); \
        mv /tmp/layer.zst "/out/bases/blobs/sha256/$digest"; \
        printf "\"%s\":{\"digest\":\"sha256:%s\",\"diffID\":\"sha256:%s\",\"size\":%s}" "$name" "$digest" "$diffid" "$size"; \
      }; \
      printf "{\"arch\":\"%s\",\"layers\":{%s,%s,%s}}\n" \
        "$TARGETARCH" "$(pack os /src/os)" "$(pack node /src/node)" "$(pack python /src/python)" \
        > /out/bases/manifest.json \
    '

# development runs live dev sessions and freezes production images from the embedded base layers at /usr/share/holon/bases.
# The pod's volume starts empty, so the compiled Go standard library lives in the image and [GODEBUG] reads it from there.
#
# [GODEBUG]: https://pkg.go.dev/cmd/go#hdr-Compile_and_install_packages_and_dependencies
FROM runtime-os AS development
COPY --from=node-src /usr/local/bin/node /usr/local/bin/node
COPY --from=node-src /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -sfn ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -sfn ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
 && npm install -g pnpm@10.34.9 \
 && rm -rf /root/.npm /tmp/*
COPY --from=addon-python-prep /py-out/opt/holon/python /opt/holon/python
COPY --from=addon-python-prep /py-out/usr/local/bin/ /usr/local/bin/
COPY --from=uv /uv /uvx /usr/local/bin/
COPY --from=golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 /usr/local/go /usr/local/go
COPY --from=build /out/pkg /usr/local/go/pkg
COPY --from=bases-pack /out/bases /usr/share/holon/bases
COPY --from=build /out/holon-mcp-runtime /
ENV HOLON_RELOAD_DIR=/app/source HOLON_BASES_DIR=/usr/share/holon/bases \
    HOME=/app TMPDIR=/tmp NODE_ENV= PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    UV_PYTHON=/usr/local/bin/python3 UV_PYTHON_PREFERENCE=only-system UV_PYTHON_DOWNLOADS=never \
    UV_CACHE_DIR=/app/.cache/uv UV_COMPILE_BYTECODE=1 \
    GOPATH=/app/.cache/go GOMODCACHE=/app/.cache/go/pkg/mod GOCACHE=/app/.cache/go-build GOTMPDIR=/app \
    CGO_ENABLED=0 GODEBUG=installgoroot=all \
    npm_config_cache=/app/.cache/npm npm_config_store_dir=/app/.cache/pnpm \
    npm_config_manage_package_manager_versions=false \
    npm_config_audit=false npm_config_fund=false npm_config_update_notifier=false \
    PATH=/usr/local/go/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
RUN --mount=type=tmpfs,target=/app \
    test "$(command -v node)" = /usr/local/bin/node \
 && test "$(command -v python3)" = /usr/local/bin/python3 \
 && test "$(command -v go)" = /usr/local/go/bin/go \
 && test "$(go list -trimpath -f '{{.Stale}}' std | sort -u)" = false \
 && test -f /usr/share/holon/bases/manifest.json
WORKDIR /app
USER 10001:10001
# tini is the pod's init: it reaps what an app or an install leaves behind when its process group is killed.
ENTRYPOINT ["tini", "--", "/holon-mcp-runtime"]
