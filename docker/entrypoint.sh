#!/bin/sh
# Container entrypoint: prepare the music engine's checkout and runtime
# configuration, then hand the process to TeleDrive.
#
# The engine (Downloader) is a separate, private repository, so its source is
# fetched here rather than baked into the image. That keeps provider secrets
# and engine code out of the image, and the token can be revoked without a
# rebuild. The checkout lands on the mounted volume, so it is fetched once
# instead of on every restart.
#
# Transport is HTTPS with a token, not SSH: outbound SSH is blocked on some of
# these platforms, and a hung git clone there leaves the container dead before
# the server ever starts.
set -eu

ENGINE_DIR="${TELEDRIVE_ENGINE_REPO:-/data/downloader}"
ENGINE_URL="${TELEDRIVE_ENGINE_URL:-https://github.com/Ilham311/Downloader.git}"
ENGINE_REF="${TELEDRIVE_ENGINE_REF:-main}"

prepare_engine() {
    if [ -f "$ENGINE_DIR/bot/__init__.py" ]; then
        echo "music: engine checkout present at $ENGINE_DIR"
        return 0
    fi

    token="${TELEDRIVE_ENGINE_TOKEN:-${GITHUB_TOKEN:-}}"
    if [ -z "$token" ]; then
        echo "music: engine not installed and no TELEDRIVE_ENGINE_TOKEN is set;" \
             "the autopilot will report unavailable" >&2
        return 0
    fi

    # Never let the clone block start-up: a hung fetch must degrade to
    # "engine unavailable", not take the whole server down with it.
    export GIT_TERMINAL_PROMPT=0
    export GIT_ASKPASS=/bin/true
    auth_url="$(printf '%s' "$ENGINE_URL" | sed "s#https://#https://x-access-token:${token}@#")"

    echo "music: fetching engine into $ENGINE_DIR"
    rm -rf "$ENGINE_DIR"
    if timeout 120 git clone --depth 1 --branch "$ENGINE_REF" "$auth_url" "$ENGINE_DIR"; then
        rm -rf "$ENGINE_DIR/.git"
        echo "music: engine ready"
    else
        rm -rf "$ENGINE_DIR"
        echo "music: engine fetch failed; the autopilot will report unavailable" >&2
    fi
}

prepare_engine

# The engine reads provider credentials from a dotenv file at its checkout
# root. Mount them from the platform's secret store instead of baking them in.
if [ -n "${TELEDRIVE_ENGINE_ENV:-}" ] && [ -f "$TELEDRIVE_ENGINE_ENV" ] \
   && [ -d "$ENGINE_DIR" ]; then
    cp "$TELEDRIVE_ENGINE_ENV" "$ENGINE_DIR/.env"
    chmod 600 "$ENGINE_DIR/.env"
    echo "music: loaded engine configuration from TELEDRIVE_ENGINE_ENV"
fi

exec "$@"
