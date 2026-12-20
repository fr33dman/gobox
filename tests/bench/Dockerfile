FROM golang:1.27.4-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/gobox-relay ./outbox/cmd/gobox-relay
RUN CGO_ENABLED=0 go build -o /out/gobox-bench ./tests/bench

FROM scratch
COPY --from=builder /out/ /app/
USER 65534
ENTRYPOINT ["/app/gobox-bench"]
