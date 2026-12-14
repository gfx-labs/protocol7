# syntax=docker/dockerfile:1
FROM golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS build
WORKDIR /src
COPY temporal/go.mod temporal/go.sum ./
COPY temporal/cmd cmd
COPY temporal/pkg pkg
RUN --mount=type=cache,target=/root/.cache/go-build --mount=type=cache,target=/go/pkg/mod \
    CGO_ENABLED=0 go build -trimpath -o /out/p7-temporal ./cmd/p7-temporal

FROM temporalio/server:1.32.2@sha256:7bf69188a6232fea14869b9cef3d94aa82a1601d99517f7e86c71f22da4e0670
LABEL org.opencontainers.image.source=https://github.com/gfx-labs/protocol7
COPY --from=build /out/p7-temporal /usr/local/bin/temporal-server
COPY --from=build /out/p7-temporal /usr/local/bin/p7-temporal
