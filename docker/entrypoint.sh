#!/bin/sh
# Container entrypoint: assemble the music engine's runtime configuration from
# the platform's secret store, then hand the process to TeleDrive.
#
# The engine (Downloader) reads provider credentials from a dotenv file at its
# checkout root. Baking them into the image would publish them with the image,
# so they arrive as environment variables and are written to a root-owned
# file at every start instead.
set -eu

ENGINE_DIR="${TELEDRIVE_ENGINE_REPO:-/opt/downloader}"
ENV_FILE="$ENGINE_DIR/.env"

# Only write when there is something to write: an empty .env is harmless but a
# half-written one is not, and dotenv would silently prefer it over the env.
if [ -n "${TELEDRIVE_ENGINE_ENV:-}" ]; then
    if [ ! -f "$TELEDRIVE_ENGINE_ENV" ]; then
        echo "engine env file not found: TELEDRIVE_ENGINE_ENV=$TELEDRIVE_ENGINE_ENV" >&2
        exit 1
    fi
    cp "$TELEDRIVE_ENGINE_ENV" "$ENV_FILE"
    chmod 600 "$ENV_FILE"
    echo "music: loaded engine configuration from TELEDRIVE_ENGINE_ENV"
fi

# WVD_FILE and the state paths default to paths relative to the engine
# checkout, and the worker runs the sidecar with its cwd set there, so the
# defaults resolve correctly as long as the checkout is writable. Keep the
# durable bits on the mounted volume when one is present.
if [ -d /data ] && [ -w /data ]; then
    export TELEDRIVE_MUSIC_DIR="${TELEDRIVE_MUSIC_DIR:-/data/music-work}"
fi

exec "$@"
