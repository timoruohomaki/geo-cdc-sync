# ----- Build stage -----
FROM golang:1.24-alpine AS builder

WORKDIR /build

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /sync ./cmd/sync

# ----- Runtime stage -----
FROM alpine:3.21

# CA roots for the outbound TLS to pygeoapi and Atlas; non-root user.
RUN apk --no-cache add ca-certificates \
    && addgroup -S app \
    && adduser -S -G app app

WORKDIR /home/app
COPY --from=builder /sync .

# The X.509 client PEM is mounted at runtime to /secrets/mongo.pem
# (referenced by MONGODB_URI's tlsCertificateKeyFile=/secrets/mongo.pem).
# The file must be readable by the `app` user.
VOLUME ["/secrets"]

USER app
ENTRYPOINT ["./sync"]
