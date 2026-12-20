FROM golang:1.27.4-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./

RUN go mod download

COPY . .

RUN CGO_ENABLED=0 go build -o /out/gobox-relay ./outbox/cmd/gobox-relay
RUN CGO_ENABLED=0 go test -c -tags=e2e -o /out/e2e.test ./tests/e2e

FROM scratch

COPY --from=builder /out/ /app/

USER 65534

ENTRYPOINT ["/app/e2e.test", "-test.v", "-test.timeout=2m"]
