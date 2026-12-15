# syntax=docker/dockerfile:1
# A small image for Cloud Run: a static binary and nothing else.
#
# In this repo, build from the repository root (the example uses zax from ../..):
#   docker build -f examples/cloud-run/Dockerfile -t zax-cloud-run .
# In a project of your own, with zax fetched into build.zig.zon (zig fetch --save),
# copy this file to the project's directory and build from there:
#   docker build -t my-service .

# Zig cross-compiles, so the build stage runs on the build machine's own
# architecture, and only the target follows the image's platform.
FROM --platform=$BUILDPLATFORM debian:bookworm-slim AS build
ARG BUILDARCH
ARG TARGETARCH
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl xz-utils \
 && rm -rf /var/lib/apt/lists/*
# Zig 0.17.1, checked against the sums of https://ziglang.org/download/index.json.
RUN set -eu; \
    case "$BUILDARCH" in \
      amd64) arch=x86_64; sum=3581863e3cbcfd0fce0efc682ce7e9e93da96668a977791d356a26d2a7e9b17a ;; \
      arm64) arch=aarch64; sum=a1546d5646eb184437918d6635ca6b762a0e889eac09cef720ee7a1ed3fe7795 ;; \
      *) echo "no Zig download for $BUILDARCH" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/zig.tar.xz "https://ziglang.org/download/0.17.1/zig-$arch-linux-0.17.1.tar.xz"; \
    echo "$sum  /tmp/zig.tar.xz" | sha256sum -c -; \
    mkdir /opt/zig; \
    tar -xJf /tmp/zig.tar.xz -C /opt/zig --strip-components=1; \
    rm /tmp/zig.tar.xz

COPY . /src
WORKDIR /src
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) target=x86_64-linux-musl ;; \
      arm64) target=aarch64-linux-musl ;; \
      *) echo "no target for $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    if [ -d examples/cloud-run ]; then \
      cd examples/cloud-run; \
    elif grep -q '"\.\./\.\."' build.zig.zon; then \
      echo "This example uses zax from ../.., which is not in the build context." >&2; \
      echo "Build from the repository root: docker build -f examples/cloud-run/Dockerfile ." >&2; \
      exit 1; \
    fi; \
    /opt/zig/zig build -Doptimize=ReleaseSafe -Dtarget=$target --prefix /out; \
    set -- /out/bin/*; \
    if [ $# -ne 1 ]; then echo "expected one executable in zig-out/bin, found: $*" >&2; exit 1; fi; \
    cp "$1" /app

# The one executable the project installs is the image's entry point, whatever its
# name; in the repository, the example is built when the context is the root.
FROM scratch
COPY --from=build /app /app
# Not root.
USER 65532:65532
ENTRYPOINT ["/app"]
