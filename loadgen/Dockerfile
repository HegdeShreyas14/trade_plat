# syntax=docker/dockerfile:1
# Build from the repository root, which holds both this directory and contract/:
#   docker build -f loadgen/Dockerfile -t loadgen .
#   docker run --rm --network host loadgen --port 9000 --duration 30

FROM alpine:3.19 AS builder
RUN apk add --no-cache g++ make linux-headers
WORKDIR /build
COPY contract ./contract
COPY loadgen ./loadgen
RUN make -C loadgen build/loadgen CXXFLAGS="-std=c++17 -O2 -Wall -Wextra -pedantic -static"

FROM scratch
COPY --from=builder /build/loadgen/build/loadgen /loadgen
USER 10001:10001
ENTRYPOINT ["/loadgen"]
