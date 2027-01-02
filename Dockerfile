# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS build
ARG TARGETARCH
ARG GO_TAGS=""
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download
COPY cmd/ cmd/
COPY internal/ internal/
# Released profile: Rhiza Core v0.57.1 / operator v0.1.12 (chart 0.1.12).
# Rhiza needs no CGO or native runtime libraries.
# Pass GO_TAGS to opt in to object-store backends (s3, gcs, azure) or Bento
# protocol connectors (bento, bento_sql, bento_redis, bento_kafka, bento_nats,
# bento_amqp, bento_mongodb, bento_sftp, bento_elasticsearch).
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build \
    ${GO_TAGS:+-tags "$GO_TAGS"} -trimpath -buildvcs=false -ldflags="-s -w" \
    -o /out/conductor ./cmd/conductor && \
    mkdir -p /out/data && chown 65532:65532 /out/data

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build --chown=65532:65532 /out/data /data
COPY --from=build --chmod=0555 /out/conductor /conductor
COPY LICENSE /usr/share/licenses/conductor/LICENSE
USER 65532:65532
ENV CONDUCTOR_DB=/data/conductor.db
WORKDIR /data
VOLUME ["/data"]
EXPOSE 8080
ENTRYPOINT ["/conductor"]
