FROM golang:1.26-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY internal ./internal
COPY cmd ./cmd
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=1 go build -trimpath -o /out/ ./cmd/coordinator ./cmd/worker

FROM debian:bookworm-slim
COPY --from=build /out/ /usr/local/bin/
USER 65532:65532
CMD ["coordinator"]
