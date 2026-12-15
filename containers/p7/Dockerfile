# syntax=docker/dockerfile:1
#
# The protocol7 commands: p7, p7-worker and p7acpshim, with git, which the
# session manager runs to place clones.
#
# It holds no harness and no toolchain for an agent. A consumer whose agent
# needs them builds its own image, with the harness it chooses. protocol7-selfdev
# does, and builds these commands from this repository's source at a pinned
# commit, so it does not wait for this image.
#
#   scripts/build-image
#
# The golang tag matches the go directive in go.mod, which
# scripts/check-image-versions enforces. Bump go.mod and then the tag here.

FROM golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd cmd
COPY pkg pkg
RUN --mount=type=cache,target=/root/.cache/go-build --mount=type=cache,target=/go/pkg/mod \
    CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
LABEL org.opencontainers.image.source=https://github.com/gfx-labs/protocol7
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates git tini && rm -rf /var/lib/apt/lists/*
# Sessions start detached shims that outlive the call that started them. tini
# is the container's first process so that it collects them when they exit.
RUN useradd --uid 1000 --user-group --create-home --shell /bin/bash p7
COPY --from=build /out/p7 /out/p7-worker /out/p7acpshim /usr/local/bin/
USER 1000:1000
WORKDIR /home/p7
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["p7-worker", "--help"]
