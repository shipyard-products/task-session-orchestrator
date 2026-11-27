FROM golang:1.25-bookworm AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/task-session-orchestrator ./cmd/task-session-orchestrator

FROM gcr.io/distroless/static-debian12:nonroot
USER nonroot:nonroot
WORKDIR /app
COPY --from=builder /out/task-session-orchestrator /usr/local/bin/task-session-orchestrator

ENV PORT=8080
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/task-session-orchestrator"]
