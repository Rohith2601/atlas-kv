# Build stage
FROM golang:1.22-alpine AS builder

WORKDIR /app
COPY go.mod ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/atlaskv-server ./cmd/server
RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/atlaskv-client ./cmd/client

# Final minimal stage
FROM alpine:3.19
RUN apk --no-cache add ca-certificates curl bash

WORKDIR /data

COPY --from=builder /bin/atlaskv-server /usr/local/bin/
COPY --from=builder /bin/atlaskv-client /usr/local/bin/

# Entrypoint wrapper that maps Fly.io env vars to CLI flags
COPY deploy/start.sh /usr/local/bin/start.sh
RUN chmod +x /usr/local/bin/start.sh

# HTTP ports (8001 for node1 dashboard, 8002 for node2/3) + Raft RPC
EXPOSE 8001 8002 9001

ENTRYPOINT ["/usr/local/bin/start.sh"]
