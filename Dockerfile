# syntax=docker/dockerfile:1

ARG GO_VERSION=1.27.5
ARG GO_IMAGE=golang:${GO_VERSION}
ARG RUNTIME_IMAGE=gcr.io/distroless/static-debian12:nonroot

FROM --platform=${BUILDPLATFORM:-linux/amd64} ${GO_IMAGE} AS builder
WORKDIR /src

ARG TARGETOS=linux
ARG TARGETARCH=amd64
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

FROM ${RUNTIME_IMAGE}
WORKDIR /
COPY --from=builder /out/ /
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/kube-ovn-operator"]
