FROM docker.io/library/golang:1.27.5-alpine AS builder

WORKDIR /src

RUN apk add --no-cache ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/ ./outbox/cmd/gobox-relay ./outbox/cmd/gobox-migrate

FROM scratch

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /out/ /app/

EXPOSE 9090

USER 65534

ENTRYPOINT ["/app/gobox-relay"]
