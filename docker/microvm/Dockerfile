FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
COPY ca.pem /ca.pem
RUN sed -i 's/http:/https:/g' /etc/apt/sources.list.d/debian.sources && \
    apt-get -o Acquire::https::CaInfo=/ca.pem update && \
    apt-get -o Acquire::https::CaInfo=/ca.pem install -y --no-install-recommends busybox-static kmod cpio e2fsprogs xz-utils
COPY kernel.deb /kernel.deb
RUN dpkg-deb -x /kernel.deb /
ENTRYPOINT ["sh", "/src/build"]
