# The control image: Peat's control layer, gateways and operator, one TypeScript program run by Bun (control/src/main.ts names the role:
# operator, control, gateway or pooler). The program imports only Node's and Bun's own modules. The pooler role runs PgBouncer, which
# this image carries: built from the release's source (pinned by its checksum) in a first stage, so that the final image holds the
# program and its one runtime library, not a compiler. Only the program is built (the documentation's tools are not in the builder). Built from the control folder: docker build -f .github/peat/control.Dockerfile control
FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS pgbouncer
ARG PGBOUNCER_VERSION=1.26.2
ARG PGBOUNCER_SHA256=bc3c7241160cda1648d34a89bea317b2a0be5db0a276b4232b4a880d603956d7
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends ca-certificates curl build-essential pkg-config libevent-dev libssl-dev \
 && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL -o /tmp/pgbouncer.tar.gz "https://www.pgbouncer.org/downloads/files/${PGBOUNCER_VERSION}/pgbouncer-${PGBOUNCER_VERSION}.tar.gz" \
 && echo "${PGBOUNCER_SHA256}  /tmp/pgbouncer.tar.gz" | sha256sum -c - \
 && tar -xzf /tmp/pgbouncer.tar.gz -C /tmp \
 && cd /tmp/pgbouncer-${PGBOUNCER_VERSION} \
 && ./configure --prefix=/usr/local --without-cares --without-c-ares --with-openssl --disable-evdns \
 && make -j"$(nproc)" pgbouncer && install -D -s pgbouncer /out/usr/local/bin/pgbouncer

FROM oven/bun:1.3.14-slim@sha256:d56a2534ffd262e92c12fd3249d3924d296d97086da773f821d7d0477435ea04
ARG REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/Zabaca/peat" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.description="Peat's control layer, gateways, pooler and operator"
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends libevent-2.1-7t64 libssl3t64 \
 && rm -rf /var/lib/apt/lists/*
COPY --from=pgbouncer /out/usr/local/bin/pgbouncer /usr/local/bin/pgbouncer
WORKDIR /app
COPY package.json tsconfig.json ./
COPY src ./src
USER 1000:1000
ENTRYPOINT ["bun", "/app/src/main.ts"]
