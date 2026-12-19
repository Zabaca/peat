# Peat's compute image for one Postgres major (PG_MAJOR, 18 by default; the workflow also
# builds it for 19): Postgres with Neon's extension (neon, neon_rmgr,
# neon_utils, neon_walredo) installed at /usr/local, and Neon's compute manager compute_ctl
# as the entrypoint, built with the default features. Only what the lab's control layer
# and tests use: compute_ctl starts and configures Postgres from a spec, and the lab's
# readiness probe runs psql. Left out of Neon's compute image: the third-party extensions
# (PostGIS and dozens more; pgvector is in the Postgres 19 image only, built by pgvector.sh
# and carried in the build context's ext/ folder), pgbouncer, local_proxy, fast_import, the metrics
# exporters, rsyslog and debugging tools. On the Ubuntu the hosted runner built them on,
# pinned by digest. The build context is the unpacked peat-images artifact.
FROM ubuntu:24.04@sha256:73b999393d07f2bf65a40373778a44dc9a6d54ad7718d29247d8ff9413c4d6a8
ARG REVISION=unknown
ARG PG_MAJOR=18
LABEL org.opencontainers.image.source="https://github.com/Zabaca/peat" \
      org.opencontainers.image.title="Peat compute, Postgres ${PG_MAJOR}" \
      org.opencontainers.image.description="Postgres ${PG_MAJOR} with Neon's extension and compute_ctl, from Peat. A fork of Neon's code; not affiliated with or endorsed by Neon or Databricks." \
      org.opencontainers.image.licenses="Apache-2.0 AND PostgreSQL" \
      org.opencontainers.image.revision="${REVISION}"
# apt-get update is tried again when it fails: Ubuntu's mirrors serve index files of the
# wrong size while they sync, which is over in minutes (.github/peat/apt-update.sh, for a build).
RUN n=0; until apt-get update; do n=$((n+1)); [ "$n" -lt 6 ] || exit 1; sleep 30; done \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      ca-certificates libcurl4t64 libicu74 libldap2 libgssapi-krb5-2 liblz4-1 \
      libreadline8t64 libseccomp2 libssl3t64 libxml2 libzstd1 zlib1g \
 && rm -rf /var/lib/apt/lists/* \
 && userdel --remove ubuntu \
 && useradd --uid 1000 --create-home --home-dir /var/db/postgres postgres \
 && mkdir -p -m 0750 /var/db/postgres/compute \
 && mkdir -p /var/db/postgres/specs /usr/local/download_extensions \
 && chown -R postgres:postgres /var/db/postgres /usr/local/download_extensions \
 && install -d -o postgres -g postgres -m 0700 /neon/cache
COPY pg/v${PG_MAJOR}/bin /usr/local/bin
COPY pg/v${PG_MAJOR}/lib /usr/local/lib
COPY pg/v${PG_MAJOR}/share /usr/local/share
# the extensions this image alone carries (package-images.sh): pgvector, in the Postgres 19 image
COPY ext/v${PG_MAJOR}/lib /usr/local/lib
COPY ext/v${PG_MAJOR}/share /usr/local/share
COPY ext/v${PG_MAJOR}/doc /usr/share/doc
COPY bin/compute_ctl /usr/local/bin/compute_ctl
COPY LICENSE NOTICE PROVENANCE /usr/share/doc/peat/
RUN ldconfig \
 && ! (ldd /usr/local/bin/* /usr/local/lib/*.so* /usr/local/lib/postgresql/*.so | grep 'not found')
USER postgres
ENTRYPOINT ["/usr/local/bin/compute_ctl"]
