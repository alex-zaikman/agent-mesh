# syntax=docker/dockerfile:1
FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0

# Use the host CA bundle only while installing the build tools.
RUN --mount=type=bind,from=assets,source=ca.pem,target=/ca.pem \
    sed -i 's|^URIs: http:|URIs: https:|' /etc/apt/sources.list.d/debian.sources \
    && apt-get -o Acquire::https::CaInfo=/ca.pem update --error-on=any \
    && apt-get -o Acquire::https::CaInfo=/ca.pem install -y --no-install-recommends \
        busybox-static \
        cpio \
        dracut-install \
        e2fsprogs \
        kmod \
    && rm -rf /var/lib/apt/lists/*

RUN --mount=type=bind,from=assets,source=kernel.deb,target=/kernel.deb \
    dpkg-deb --extract /kernel.deb /

WORKDIR /rootfs
COPY drivers ./
COPY --chmod=755 init ./init
COPY --chmod=755 shim ./bin/agent-mesh-mcp
COPY --chmod=755 build /usr/local/bin/build-guest

ENTRYPOINT ["/usr/local/bin/build-guest"]
