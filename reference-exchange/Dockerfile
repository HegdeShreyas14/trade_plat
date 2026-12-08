# syntax=docker/dockerfile:1
# Build from the repository root, which holds both this directory and contract/:
#   docker build -f reference-exchange/Dockerfile -t reference-exchange .
#   docker run --rm -p 9000:9000 reference-exchange

FROM alpine:3.19 AS builder
RUN apk add --no-cache g++ make linux-headers
WORKDIR /build
COPY contract ./contract
COPY reference-exchange ./reference-exchange
# A static binary runs in an empty image, which is how submissions will run too.
RUN make -C reference-exchange CXXFLAGS="-std=c++17 -O2 -Wall -Wextra -pedantic -static"

FROM scratch
COPY --from=builder /build/reference-exchange/build/reference-exchange /reference-exchange
USER 10001:10001
EXPOSE 9000
ENTRYPOINT ["/reference-exchange"]
