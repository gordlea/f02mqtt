#!/usr/bin/with-contenv bashio

bashio::log.info "Starting f02mqtt"

export RUST_LOG="$(bashio::config 'logLevel')"

# --- flipper ---------------------------------------------------------------------------------

if bashio::config.has_value 'serial_port'; then
    export F02MQTT_SERIAL_PORT="$(bashio::config 'serial_port')"
    bashio::log.info "using serial port ${F02MQTT_SERIAL_PORT}"
else
    bashio::log.info "no serial port configured, looking for a Flipper automatically"
fi

for option in subghz_path subghz_app_name tap_duration_ms max_hold_seconds retrigger_ms \
              app_idle_close_seconds rescan_interval_minutes memory_log_minutes; do
    if bashio::config.has_value "${option}"; then
        export "F02MQTT_${option^^}=$(bashio::config "${option}")"
    fi
done

# include / exclude are lists in the add-on options and comma separated for the binary.
# An empty exclude list must stay empty rather than fall back to the binary's default.
export F02MQTT_INCLUDE="$(bashio::config 'include' | sed '/^null$/d;/^$/d' | paste -sd, -)"
export F02MQTT_EXCLUDE="$(bashio::config 'exclude' | sed '/^null$/d;/^$/d' | paste -sd, -)"

# --- web remote (sidebar panel) --------------------------------------------------------------

# bashio renamed addon.* to app.*; the old names still work but log a deprecation warning.
if declare -F bashio::app.ingress_port >/dev/null; then
    export F02MQTT_WEB_PORT="$(bashio::app.ingress_port)"
else
    export F02MQTT_WEB_PORT="$(bashio::addon.ingress_port)"
fi
# only Home Assistant's ingress proxy may talk to it; it does the authentication
export F02MQTT_WEB_ALLOW="172.30.32.2"

# --- mqtt ------------------------------------------------------------------------------------

# The Supervisor only offers an mqtt service when a broker add-on that registers one (Mosquitto)
# is installed. Brokers such as EMQX don't, and asking for a missing service is a fatal error in
# bashio, so only ask when it is there.
HAS_MQTT_SERVICE=false
if bashio::services.available "mqtt"; then
    HAS_MQTT_SERVICE=true
fi

if bashio::config.true 'mqtt_force_anonymous_credentials'; then
    bashio::log.info "forcing anonymous mqtt credentials"
else
    # If the user has supplied any override mqtt settings, use them, otherwise
    # use the mqtt service settings from home-assistant
    if bashio::config.has_value 'override_mqtt_username'; then
        export F02MQTT_MQTT_USERNAME="$(bashio::config 'override_mqtt_username')"
        bashio::log.info "found user supplied override_mqtt_username: ${F02MQTT_MQTT_USERNAME}"
    elif bashio::var.true "${HAS_MQTT_SERVICE}"; then
        export F02MQTT_MQTT_USERNAME=$(bashio::services mqtt "username")
        bashio::log.info "using mqtt service username from home-assistant: ${F02MQTT_MQTT_USERNAME}"
    fi

    if bashio::config.has_value 'override_mqtt_password'; then
        export F02MQTT_MQTT_PASSWORD="$(bashio::config 'override_mqtt_password')"
        bashio::log.info "found user supplied override_mqtt_password"
    elif bashio::var.true "${HAS_MQTT_SERVICE}"; then
        export F02MQTT_MQTT_PASSWORD=$(bashio::services mqtt "password")
        bashio::log.info "using mqtt service password from home-assistant"
    fi
fi

if bashio::config.has_value 'override_mqtt_url'; then
    export F02MQTT_MQTT_URL="$(bashio::config 'override_mqtt_url')"
    bashio::log.info "found user supplied override_mqtt_url: ${F02MQTT_MQTT_URL}"
elif bashio::var.false "${HAS_MQTT_SERVICE}"; then
    bashio::exit.nok "Home Assistant has no MQTT service (it comes with the Mosquitto add-on). Set override_mqtt_url to your broker, e.g. mqtt://a0d7b954-emqx:1883 for the EMQX add-on."
else
    MQTT_HOST=$(bashio::services mqtt "host")
    if ! bashio::var.has_value "${MQTT_HOST}"; then
        # default if mqtt service doesn't return anything
        MQTT_HOST="homeassistant"
    fi

    MQTT_PORT=$(bashio::services mqtt "port")
    if ! bashio::var.has_value "${MQTT_PORT}"; then
        # default if mqtt service doesn't return anything
        MQTT_PORT="1883"
    fi

    MQTT_URL_PROTOCOL="mqtt"
    if bashio::var.true "$(bashio::services mqtt "ssl")"; then
        MQTT_URL_PROTOCOL="mqtts"
    fi
    export F02MQTT_MQTT_URL="${MQTT_URL_PROTOCOL}://${MQTT_HOST}:${MQTT_PORT}"
    bashio::log.info "using mqtt service url from home-assistant: ${F02MQTT_MQTT_URL}"
fi

if bashio::config.has_value 'mqtt_tls_ca_file'; then
    export F02MQTT_MQTT_TLS_CA_FILE="$(bashio::config 'mqtt_tls_ca_file')"
    bashio::log.info "found user supplied mqtt_tls_ca_file: ${F02MQTT_MQTT_TLS_CA_FILE}"
fi

if bashio::config.has_value 'mqtt_discovery_prefix'; then
    export F02MQTT_MQTT_DISCOVERY_TOPIC="$(bashio::config 'mqtt_discovery_prefix')"
fi

if bashio::config.has_value 'mqtt_base_topic'; then
    export F02MQTT_MQTT_BASE_TOPIC="$(bashio::config 'mqtt_base_topic')"
fi

if bashio::config.has_value 'mqtt_clientid'; then
    export F02MQTT_MQTT_CLIENTID="$(bashio::config 'mqtt_clientid')"
fi

# exec so SIGTERM from the supervisor reaches f02mqtt, which then stops any transmission
exec f02mqtt
