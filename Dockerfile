# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/gomq-broker ./cmd/broker \
    && CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/gomqctl ./cmd/gomqctl
FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata \
    && adduser -D -H -u 10001 gomq \
    && mkdir -p /data /etc/gomq \
    && chown -R gomq:gomq /data /etc/gomq
COPY --from=build /out/gomq-broker /out/gomqctl /usr/local/bin/
COPY configs/gomq.yaml /etc/gomq/gomq.yaml
USER gomq
EXPOSE 9092 8080 9090
VOLUME ["/data"]
ENTRYPOINT ["gomq-broker"]
CMD ["-config", "/etc/gomq/gomq.yaml"]
