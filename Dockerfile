# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM docker.io/library/golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/hookspool ./cmd/hookspool \
 && mkdir /out/data

FROM gcr.io/distroless/static-debian12:nonroot
LABEL org.opencontainers.image.source="https://github.com/SamTV12345/hookspool"
COPY --from=build /out/hookspool /hookspool
COPY --from=build --chown=nonroot:nonroot /out/data /data
USER nonroot
EXPOSE 8080 8081
ENTRYPOINT ["/hookspool"]
