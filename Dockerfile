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
RUN apk --no-cache add ca-certificates curl

WORKDIR /data

COPY --from=builder /bin/atlaskv-server /usr/local/bin/
COPY --from=builder /bin/atlaskv-client /usr/local/bin/

EXPOSE 8001 9001

ENTRYPOINT ["atlaskv-server"]
