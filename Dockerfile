# Container image for the capture proxy. Build from the repo root:
#   docker build --build-arg VERSION=v1.2.3 -t lumecount-proxy:v1.2.3 .
# The proxy listens on loopback by default. That is right for a Kubernetes
# sidecar, which shares the app's network namespace. For `docker run -p`,
# set LISTEN_ADDR=0.0.0.0:8081 and publish the port to 127.0.0.1 only: the
# proxy has no authentication of its own. See docs/proxy.md.
# The build stage runs on the builder's own platform and cross-compiles, so a
# multi-platform image needs no emulation.
FROM --platform=$BUILDPLATFORM golang:1.26.11 AS build
ARG VERSION=dev
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
# The module has no dependencies outside the standard library, so there is
# no go.sum and nothing to download first.
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -buildvcs=false \
    -ldflags "-s -w -buildid= -X main.version=${VERSION}" \
    -o /out/lumecount-proxy ./cmd/lumecount-proxy

# distroless/static has CA certificates for the HTTPS upstream and the
# metering service, no shell, and runs as a non-root user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/lumecount-proxy /lumecount-proxy
EXPOSE 8081
USER nonroot:nonroot
ENTRYPOINT ["/lumecount-proxy"]
