FROM --platform=$BUILDPLATFORM node:24-bookworm-slim AS web
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund --prefer-offline
COPY web/ ./
ARG NODE_OPTIONS="--max-old-space-size=1536"
ARG RAYON_NUM_THREADS=2
ARG TOKIO_WORKER_THREADS=2
ARG UV_THREADPOOL_SIZE=2
ARG MIMALLOC_PURGE_DELAY=0
RUN NODE_OPTIONS="$NODE_OPTIONS" \
    RAYON_NUM_THREADS="$RAYON_NUM_THREADS" \
    TOKIO_WORKER_THREADS="$TOKIO_WORKER_THREADS" \
    UV_THREADPOOL_SIZE="$UV_THREADPOOL_SIZE" \
    MIMALLOC_PURGE_DELAY="$MIMALLOC_PURGE_DELAY" \
    ./node_modules/.bin/vp build

FROM scratch AS web-assets
COPY --from=web /src/internal/webui/dist /

FROM --platform=$BUILDPLATFORM golang:1.27-bookworm AS build
ARG TARGETARCH
ARG ZIG=0.16.0
ARG SPIDERMONKEY=v159.0-aistudio2api.7
ARG LIBWEBP=v1.6.0-aistudio2api.1
RUN apt-get update && apt-get install -y --no-install-recommends xz-utils && rm -rf /var/lib/apt/lists/* \
    && mkdir /opt/spidermonkey /opt/libwebp \
    && bash -euo pipefail -c '\
        (curl -fsSL "https://ziglang.org/download/$ZIG/zig-$(uname -m)-linux-$ZIG.tar.xz" | tar -xJ -C /opt && mv /opt/zig-* /opt/zig) & p1=$!; \
        (curl -fsSL "https://github.com/Mag1cFall/firefox/releases/download/$SPIDERMONKEY/spidermonkey-$SPIDERMONKEY-linux-$TARGETARCH.tar.gz" | tar -xz -C /opt/spidermonkey) & p2=$!; \
        (curl -fsSL "https://github.com/Mag1cFall/libwebp/releases/download/$LIBWEBP/libwebp-$LIBWEBP-linux-$TARGETARCH.tar.gz" | tar -xz -C /opt/libwebp) & p3=$!; \
        wait "$p1" && wait "$p2" && wait "$p3"'
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd/ cmd/
COPY internal/ internal/
COPY --from=web-assets / internal/webui/dist
ARG VERSION=v0.4.2
ARG GO_BUILD_P=2
ARG CGO_CFLAGS="-O2"
ARG CGO_CXXFLAGS="-O2"
ARG GOGC=50
ARG GOMEMLIMIT=1536MiB
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build --mount=type=cache,target=/root/.cache/zig \
    target=$([ "$TARGETARCH" = arm64 ] && echo aarch64 || echo x86_64) \
    && link="" \
    && if [ -n "$VERSION" ]; then link="-X github.com/Mag1cFall/AIStudio2API/internal/app.version=$VERSION"; fi \
    && p_flag="" \
    && if [ -n "$GO_BUILD_P" ]; then p_flag="-p $GO_BUILD_P"; export GOMAXPROCS="$GO_BUILD_P"; fi \
    && case "$GO_BUILD_P" in ''|*[!0-9]*) ;; *) \
        if [ "$GO_BUILD_P" -gt 0 ] && command -v taskset >/dev/null 2>&1; then \
            cpu_list=$( \
                set -f; raw=$(taskset -pc $$ 2>/dev/null) || exit 0; raw=${raw##*:}; \
                IFS=,; n=0; out=""; \
                for part in $raw; do \
                    part=${part#"${part%%[! ]*}"}; part=${part%"${part##*[! ]}"}; \
                    case "$part" in *-*) c=${part%%-*}; end=${part#*-} ;; *) c=$part; end=$part ;; esac; \
                    case "$c" in ''|*[!0-9]*) continue ;; esac; \
                    case "$end" in ''|*[!0-9]*) continue ;; esac; \
                    while [ "$c" -le "$end" ] && [ "$n" -lt "$GO_BUILD_P" ]; do \
                        out="${out:+$out,}$c"; c=$((c + 1)); n=$((n + 1)); \
                    done; \
                    [ "$n" -ge "$GO_BUILD_P" ] && break; \
                done; \
                printf '%s' "$out" \
            ); \
            if [ -n "$cpu_list" ]; then taskset -pc "$cpu_list" $$ >/dev/null 2>&1 || true; fi; \
        fi ;; \
    esac \
    && CGO_ENABLED=1 GOOS=linux GOARCH=$TARGETARCH \
    ZIG_GLOBAL_CACHE_DIR=/root/.cache/zig ZIG_LOCAL_CACHE_DIR=/root/.cache/zig \
    CC="/opt/zig/zig cc -target $target-linux-musl" CXX="/opt/zig/zig c++ -target $target-linux-musl" \
    CGO_CFLAGS="$CGO_CFLAGS" CGO_CXXFLAGS="$CGO_CXXFLAGS" \
    CGO_CPPFLAGS="-I/opt/spidermonkey/include -I/opt/libwebp/include" CGO_LDFLAGS="-L/opt/spidermonkey/lib -L/opt/libwebp/lib" \
    GOGC="$GOGC" GOMEMLIMIT="$GOMEMLIMIT" \
    go build $p_flag -trimpath -tags netgo,osusergo -ldflags="-s -w -linkmode external -extldflags '-static -Wl,--strip-all -Wl,--gc-sections' $link" -o /out/aistudio2api ./cmd/aistudio2api

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates tzdata tini \
    libgtk-3-0 libasound2 libnss3 libdbus-glib-1-2 libxtst6 libxrandr2 libgbm1 libxkbcommon0 \
    libpango-1.0-0 libcairo2 libxcomposite1 libxdamage1 libxfixes3 libx11-xcb1 \
    xvfb \
    && rm -rf /var/lib/apt/lists/* /var/cache/apt/archives/* /usr/share/doc/* /usr/share/man/* /usr/share/info/*
WORKDIR /data
ENV LISTEN_ADDR=0.0.0.0:2048
ENV PREVIEW_LISTEN_ADDR=0.0.0.0:2050
EXPOSE 2048 2050
ENTRYPOINT ["/usr/bin/tini", "-s", "--"]
CMD ["aistudio2api", "-open-ui=false"]

FROM alpine:3.21 AS runtime-slim
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /data
ENV LISTEN_ADDR=0.0.0.0:2048
ENV PREVIEW_LISTEN_ADDR=0.0.0.0:2050
EXPOSE 2048 2050
CMD ["aistudio2api", "-open-ui=false"]

FROM runtime AS release
ARG TARGETARCH
COPY release/linux-$TARGETARCH/aistudio2api /usr/local/bin/aistudio2api

FROM runtime-slim AS release-slim
ARG TARGETARCH
COPY release/linux-$TARGETARCH/aistudio2api /usr/local/bin/aistudio2api

FROM runtime-slim AS slim
ARG VERSION=v0.4.2
LABEL org.opencontainers.image.version="${VERSION}"
COPY --from=build /out/aistudio2api /usr/local/bin/aistudio2api

FROM runtime
ARG VERSION=v0.4.2
LABEL org.opencontainers.image.version="${VERSION}"
COPY --from=build /out/aistudio2api /usr/local/bin/aistudio2api
