ARG IMAGE=scratch
FROM ${IMAGE}

COPY python/ /usr/local/tachles/
HEALTHCHECK NONE
