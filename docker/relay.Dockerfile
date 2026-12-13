ARG IMAGE=scratch
FROM scratch AS bundle
ARG SERIES
COPY python/ /usr/local/agentmesh/
COPY wheels/ /usr/local/agentmesh/lib/python${SERIES}/site-packages/
COPY agentmesh/ /usr/local/agentmesh/lib/python${SERIES}/site-packages/agentmesh/

FROM ${IMAGE}
COPY --from=bundle /usr/local/agentmesh /usr/local/agentmesh
HEALTHCHECK NONE
