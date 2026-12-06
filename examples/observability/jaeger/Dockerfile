FROM golang:1.27.3-alpine AS build
# The build context is the trans repository root: the example's go.mod
# replaces trans with the checkout, so the image builds the current code.
WORKDIR /src
COPY . .
WORKDIR /src/examples/observability
RUN CGO_ENABLED=0 GOWORK=off go build -mod=readonly -trimpath -o /out/demo ./jaeger

FROM scratch
COPY --from=build /out/demo /demo
USER 65532:65532
ENTRYPOINT ["/demo"]
