ARG IMAGE=scratch
FROM ${IMAGE}

COPY python/ /usr/local/agentmesh/
HEALTHCHECK NONE
