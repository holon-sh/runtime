# RUNTIME_IMAGE is the published runtime stage the development image is built on. A release builds and pushes runtime,
# then builds development on that digest, so the development image names by digest the image its apps are frozen on.
ARG RUNTIME_IMAGE=runtime
ARG SDK_GO_VERSION=v0.0.1-dev.32

FROM ghcr.io/astral-sh/uv:0.13.1@sha256:4a1f3666816dafadd20ceb71eac9a7d56d7ef30279f7d64048519ab901ada336 AS uv

FROM --platform=$BUILDPLATFORM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS build
ARG TARGETARCH
ARG SDK_GO_VERSION
ADD --checksum=sha256:4eaff58b2c5bf30d0934027572dd0b5bbb60d2a1af309230b53662d4b1d45599 https://github.com/Schniz/fnm/releases/download/v1.39.0/fnm-arm64.zip /fnm-arm64.zip
ADD --checksum=sha256:7807664f39d39fc518da1c35ba0181e4b3267603c4b1dedeb4b5fc6ae440a224 https://github.com/Schniz/fnm/releases/download/v1.39.0/fnm-linux.zip /fnm-amd64.zip
RUN unzip -q /fnm-$TARGETARCH.zip -d /out && chmod 0755 /out/fnm
# The standard library, compiled as for a Go app. Of the flags of that build, only -trimpath matters to the compiler.
RUN GODEBUG=installgoroot=all CGO_ENABLED=0 GOARCH=$TARGETARCH go install -trimpath -pkgdir=/out/pkg/linux_$TARGETARCH std
RUN mkdir -p /tmp/warm /out/go/mod /out/go/build \
 && printf 'module warm\ngo 1.27.0\n' > /tmp/warm/go.mod \
 && (cd /tmp/warm \
     && GOMODCACHE=/out/go/mod GOCACHE=/tmp/warm-cache GODEBUG=installgoroot=all CGO_ENABLED=0 GOARCH=$TARGETARCH go get github.com/holon-sh/sdk-go@$SDK_GO_VERSION \
     && GOMODCACHE=/out/go/mod GOCACHE=/out/go/build GODEBUG=installgoroot=all CGO_ENABLED=0 GOARCH=$TARGETARCH go build -buildvcs=false -trimpath -pkgdir=/out/pkg/linux_$TARGETARCH github.com/holon-sh/sdk-go github.com/holon-sh/sdk-go/files) \
 && find /out/go/mod/cache/download -type f ! \( -name '*.info' -o -name '*.mod' -o -name '*.ziphash' \) -delete \
 && rm -rf /tmp/warm /tmp/warm-cache /out/go/mod/cache/download/sumdb /out/go/build/README /out/go/build/trim.txt \
 && find /out/go/build -type d -empty -delete \
 && chmod -R a+rX /out/go
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY host host
COPY development development
# The supervisor names the images it freezes after what builds them: its own code, and the tools this file pins.
RUN builder=$(find go.* cmd host development -type f ! -name '*_test.go' | sort | xargs cat | sha256sum | cut -c1-64) \
 && CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w -X github.com/holon-sh/runtime/host.builder=$builder" -o /out/holon-mcp-runtime ./cmd/holon-mcp-runtime

# runtime is what an app runs on, in a development pod and in production: the operating system, an init, Node and the
# two Pythons. Its environment is the one an app sees in production. Python's compiled files go by the hash of their source,
# here and in what is installed below, because images do not keep the files' times.
FROM node:24.22.3-bookworm-slim@sha256:873f586f3794f52281bd039bf02c048a0be08fde619338f9941bad1eb6b34530 AS runtime
RUN apt-get update && apt-get upgrade -y && apt-get install -y ca-certificates libatomic1 netbase tini \
 && rm -rf /var/lib/apt/lists/* /var/log/apt /var/log/dpkg.log /var/cache/ldconfig/aux-cache
RUN --mount=from=uv,source=/uv,target=/uv \
    UV_PYTHON_INSTALL_DIR=/opt/uv/python UV_PYTHON_BIN_DIR=/usr/local/bin PYC_INVALIDATION_MODE=CHECKED_HASH /uv python install --compile-bytecode 3.13 3.15 && chmod -R a+rX /opt/uv && rm -rf /root/.cache
ENV HOME=/tmp NODE_ENV=production PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    PATH=/app/source/.toolchain/node/current/bin:$PATH
WORKDIR /app
USER 10001:10001
# An app starts under an init, which hands a signal to all of the app's processes and reaps what they leave behind.
ENTRYPOINT ["tini", "-g", "--"]

# development is runtime with what builds an app: Go, uv, fnm, pnpm and the supervisor. Its tools keep their files on the
# pod's volume. Development dependencies are installed for Node, whose build needs them, and not for Python. The volume
# starts empty, and the first build of a Go app on it would compile the standard library, so the image holds that compiled,
# and [GODEBUG] has Go read it from there.
#
# [GODEBUG]: https://pkg.go.dev/cmd/go#hdr-Compile_and_install_packages_and_dependencies
FROM ${RUNTIME_IMAGE} AS development
ARG RUNTIME_IMAGE
ARG SDK_GO_VERSION
USER root
COPY --from=golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 /usr/local/go /usr/local/go
COPY --from=build /out/pkg /usr/local/go/pkg
COPY --from=uv /uv /uvx /usr/local/bin/
COPY --from=build /out/fnm /usr/local/bin/
RUN npm install -g pnpm@10.34.9 && rm -rf /tmp/node-compile-cache /tmp/.npm
COPY --from=build /out/go /opt/holon/go
RUN node=/opt/holon/seed/.toolchain/node && version=node-versions/$(node --version)/installation \
 && mkdir -p $node/$version $node/aliases && ln -s /usr/local/bin $node/$version/bin && ln -s ../$version $node/aliases/default
ENV HOLON_RELOAD_DIR=/app/source HOLON_SOURCE_SEED=/opt/holon/seed HOLON_BASE_IMAGE=$RUNTIME_IMAGE \
    HOME=/app NODE_ENV= \
    FNM_DIR=/app/source/.toolchain/node FNM_MULTISHELL_PATH=/app/source/.toolchain/node/current FNM_VERSION_FILE_STRATEGY=recursive \
    UV_PYTHON_INSTALL_DIR=/app/source/.toolchain/python UV_COMPILE_BYTECODE=1 PYC_INVALIDATION_MODE=CHECKED_HASH UV_NO_DEV=1 \
    GOPATH=/app/.cache/go GOMODCACHE=/app/.cache/go/pkg/mod GOCACHE=/app/.cache/go-build GOTMPDIR=/app \
    CGO_ENABLED=0 GODEBUG=installgoroot=all HOLON_GO_SEED=/opt/holon/go \
    npm_config_cache=/app/.cache/npm npm_config_audit=false npm_config_fund=false npm_config_update_notifier=false \
    PATH=/usr/local/go/bin:$PATH
RUN --mount=type=tmpfs,target=/app \
    mkdir -p /app/check $(dirname $GOMODCACHE) \
 && cp -a $HOLON_GO_SEED/mod $GOMODCACHE && cp -r $HOLON_GO_SEED/build $GOCACHE \
 && printf 'module check\ngo 1.27.0\nrequire github.com/holon-sh/sdk-go %s\n' "$SDK_GO_VERSION" > /app/check/go.mod \
 && cd /app/check \
 && if ! GOPROXY=off GOSUMDB=off go build -v -mod=mod -buildvcs=false -trimpath github.com/holon-sh/sdk-go github.com/holon-sh/sdk-go/files >/app/check.out 2>&1 \
    || grep -qv '^go: ' /app/check.out; then cat /app/check.out >&2; exit 1; fi
RUN --mount=type=tmpfs,target=/app cp -a $HOLON_SOURCE_SEED $HOLON_RELOAD_DIR && cd $HOLON_RELOAD_DIR && fnm use --install-if-missing \
 && test "$(command -v node)" = $FNM_MULTISHELL_PATH/bin/node && test "$(command -v go)" = /usr/local/go/bin/go \
 && test "$(go list -trimpath -f '{{.Stale}}' std | sort -u)" = false
COPY --from=build /out/holon-mcp-runtime /
USER 10001:10001
# tini is the pod's init: it reaps what an app or an install leaves behind when its process group is killed.
ENTRYPOINT ["tini", "--", "/holon-mcp-runtime"]
