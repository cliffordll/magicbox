ARG APISIX_IMAGE=apache/apisix:3.17.0-ubuntu
FROM ${APISIX_IMAGE} AS dns-patch
USER root
COPY patches/dns-upstream-recovery.awk /tmp/dns-upstream-recovery.awk
RUN awk -f /tmp/dns-upstream-recovery.awk /usr/local/apisix/apisix/utils/upstream.lua \
      > /tmp/upstream.lua

FROM ${APISIX_IMAGE}
COPY --from=dns-patch /tmp/upstream.lua /usr/local/apisix/apisix/utils/upstream.lua

LABEL org.opencontainers.image.title="MagicBox Gateway" \
      org.opencontainers.image.description="MagicBox APISIX gateway runtime" \
      org.opencontainers.image.version="v1.0"
