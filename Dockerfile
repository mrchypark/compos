# syntax=docker/dockerfile:1.25

FROM golang:1.27.5-trixie AS go-build
WORKDIR /app

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY cmd ./cmd
COPY internal ./internal

ARG RHIZA_BUILD_TAGS=""

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build ${RHIZA_BUILD_TAGS:+-tags=${RHIZA_BUILD_TAGS}} -trimpath -ldflags="-s -w" -o /out/compos-server ./cmd/server \
    && mkdir -p /out/data

FROM gcr.io/distroless/static-debian12:nonroot AS server

COPY --from=go-build /out/compos-server /usr/local/bin/compos-server
COPY --from=go-build --chown=65532:65532 /out/data /data
COPY LICENSE THIRD_PARTY_NOTICES.md THIRD_PARTY_LICENSES.txt /usr/share/doc/compos/

USER 65532:65532
WORKDIR /data

ENV COMPOS_BIND=0.0.0.0:7878
EXPOSE 7878

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/compos-server", "-healthcheck", "http://127.0.0.1:7878/api/v1/health"]

ENTRYPOINT ["/usr/local/bin/compos-server"]
