# syntax=docker/dockerfile:1
#
# One Dockerfile, two deliverables:
#   --target standalone   plain Debian image for running outside Home Assistant
#   --target addon        Home Assistant add-on image (needs BUILD_FROM / BUILD_ARCH / BUILD_VERSION)
#
# Both share the `builder` stage, so each architecture compiles the Rust binary once.
# Build natively per architecture (see .github/workflows/release.yml); there is no cross-compiling here.

ARG BUILD_FROM=ghcr.io/home-assistant/amd64-base-debian:trixie

# --- build ----------------------------------------------------------------------------------
FROM rust:1-slim-trixie AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# the web remote's page is include_str!'d into the binary
COPY web ./web
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked \
    && cp target/release/f02mqtt /f02mqtt

# --- standalone -----------------------------------------------------------------------------
# Pass the Flipper in with e.g. --device /dev/serial/by-id/usb-Flipper_...-if00:/dev/flipper
FROM debian:trixie-slim AS standalone
ENV F02MQTT_SERIAL_PORT=/dev/flipper \
    F02MQTT_MQTT_URL=mqtt://mymqttbroker:1883 \
    F02MQTT_MQTT_DISCOVERY_TOPIC=homeassistant \
    RUST_LOG=f02mqtt=info \
    TZ=Etc/UTC
RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /f02mqtt /usr/local/bin/f02mqtt
COPY docker/docker-entrypoint.sh /docker-entrypoint.sh
RUN chmod +x /docker-entrypoint.sh
EXPOSE 8099
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["/docker-entrypoint.sh"]

# --- home assistant add-on ------------------------------------------------------------------
FROM ${BUILD_FROM} AS addon
ARG BUILD_ARCH=amd64
ARG BUILD_VERSION=dev
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /f02mqtt /usr/local/bin/f02mqtt
COPY addon/run.sh /run.sh
RUN chmod +x /run.sh
LABEL \
    io.hass.name="Flipper Zero 2 MQTT" \
    io.hass.description="Send Flipper Zero Sub-GHz recordings from Home Assistant over mqtt" \
    io.hass.type="addon" \
    io.hass.arch="${BUILD_ARCH}" \
    io.hass.version="${BUILD_VERSION}" \
    org.opencontainers.image.source="https://github.com/gordlea/f02mqtt" \
    org.opencontainers.image.version="${BUILD_VERSION}"
CMD ["/run.sh"]
