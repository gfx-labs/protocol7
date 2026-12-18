# syntax=docker/dockerfile:1
#
# The SPIFFE Temporal server: upstream's server image with its binary replaced
# by p7-temporal. The golang tag matches the go directive and the
# temporalio/server tag matches go.temporal.io/server in temporal/go.mod, so
# the runtime and schema assets come from the release the binary is built
# from. scripts/check-image-versions enforces both. Bump temporal/go.mod and
# then the tags here.
FROM golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS build
WORKDIR /src
COPY temporal/go.mod temporal/go.sum ./
COPY temporal/cmd cmd
COPY temporal/pkg pkg
RUN --mount=type=cache,target=/root/.cache/go-build --mount=type=cache,target=/go/pkg/mod \
    CGO_ENABLED=0 go build -trimpath -o /out/p7-temporal ./cmd/p7-temporal

FROM temporalio/server:1.32.3@sha256:58396de462cc6bba5fc9590412ca1a1e7a112f2a1ae048b1db93b0ca5d8aa3a3
LABEL org.opencontainers.image.source=https://github.com/gfx-labs/protocol7
COPY --from=build /out/p7-temporal /usr/local/bin/temporal-server
COPY --from=build /out/p7-temporal /usr/local/bin/p7-temporal
