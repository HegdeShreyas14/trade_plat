# syntax=docker/dockerfile:1
# The image submissions are built in, and then run in. Build from the repository root:
#   docker build -f pipeline/builder.Dockerfile -t trade-plat/exchange-builder .
#
# Submissions run in this image too, rather than an empty one, because a CMake or
# Makefile build may link dynamically and then needs the C++ runtime library.
FROM alpine:3.19
RUN apk add --no-cache g++ make cmake linux-headers
# Lets a submission #include "exchange_protocol.h" without shipping a copy.
COPY contract/exchange_protocol.h /usr/local/include/exchange_protocol.h
COPY pipeline/build-exchange.sh /usr/local/bin/build-exchange
RUN chmod 755 /usr/local/bin/build-exchange
