ARG RUST_VERSION=1
ARG DEBIAN_CODENAME=trixie
ARG BINS="bootnode node portal"

# build env
FROM rust:${RUST_VERSION}-slim-${DEBIAN_CODENAME} AS builder
ARG BINS
WORKDIR /build

ENV SQLX_OFFLINE=true

COPY . .

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/target \
    set -eux; \
    bin_args=""; \
    for b in $BINS; do bin_args="$bin_args --bin $b"; done; \
    cargo build --release --locked $bin_args; \
    mkdir /out; \
    for b in $BINS; do cp "target/release/$b" /out/; done

# run env
FROM debian:${DEBIAN_CODENAME}-slim AS runtime

# ca-certificates: TLS roots. iproute2: tc/netem for latency, loss and partition tests.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates iproute2 \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app \
    && mkdir /home/app /data \
    && chown app:app /home/app /data

COPY --from=builder --chown=app:app /out/ /home/app/

ENV PATH="/home/app:${PATH}"
ENV RUST_LOG=info
USER app
WORKDIR /data
