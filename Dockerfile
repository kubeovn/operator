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
    -o /out/kube-ovn-operator ./cmd

FROM --platform=${TARGETPLATFORM:-linux/amd64} ${RUNTIME_IMAGE}
WORKDIR /
COPY --from=builder /out/kube-ovn-operator /usr/local/bin/kube-ovn-operator
COPY --chmod=0444 LICENSE /usr/share/licenses/kube-ovn-operator/LICENSE
COPY --chmod=0444 pkg/render/assets/crds/LICENSE.network-policy-api /usr/share/licenses/network-policy-api/LICENSE
COPY --chmod=0444 bundle.json /etc/kube-ovn-operator/bundle.json
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/kube-ovn-operator"]
