# syntax=docker/dockerfile:1

# renovate: datasource=golang-version depName=go
ARG GO_VERSION=1.27.5
ARG GO_IMAGE=golang:${GO_VERSION}
ARG RUNTIME_IMAGE=ubuntu:26.04

FROM --platform=${BUILDPLATFORM} ${GO_IMAGE} AS builder
WORKDIR /src

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev

COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -mod=readonly -buildvcs=false -trimpath -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/usr/local/bin/kube-ovn-operator ./cmd

# COPY --chmod=0444 can also remove search permission from new parent directories.
RUN install -D -m 0444 config/kube-ovn/release.json /out/etc/kube-ovn-operator/release.json && \
    install -D -m 0444 LICENSE /out/usr/share/licenses/kube-ovn-operator/LICENSE && \
    install -D -m 0444 pkg/render/assets/crds/LICENSE.network-policy-api /out/usr/share/licenses/network-policy-api/LICENSE

FROM ${RUNTIME_IMAGE} AS ubuntu
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get -o APT::Update::Error-Mode=any update && \
    apt-get upgrade -y && \
    apt-get install -y --no-install-recommends ca-certificates tzdata && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* /var/cache/apt/* /tmp/* /var/tmp/* && \
    rm -f /var/log/apt/*.log /var/log/apt/*.log.xz /var/log/dpkg.log \
        /var/log/alternatives.log /var/cache/debconf/*-old && \
    test -s /etc/ssl/certs/ca-certificates.crt && \
    test -s /usr/share/zoneinfo/Etc/UTC

# Copy only the updated filesystem so replaced packages don't occupy earlier layers.
FROM scratch
ENV PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
COPY --from=ubuntu / /
WORKDIR /
COPY --from=builder --chown=0:0 /out/ /
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/kube-ovn-operator"]
