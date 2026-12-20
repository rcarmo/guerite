FROM golang:1.24-alpine AS build

WORKDIR /src
COPY go/go.mod ./
RUN go mod download
COPY go ./

RUN CGO_ENABLED=0 GOOS=linux go build -tags timetzdata -trimpath -ldflags="-s -w" -o /out/guerite ./cmd/guerite

FROM alpine:3.21
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/guerite /usr/local/bin/guerite
ENTRYPOINT ["guerite"]
