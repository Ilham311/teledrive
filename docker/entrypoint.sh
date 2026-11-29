#!/bin/sh
# Container entrypoint: prepare the music engine's checkout and runtime
# configuration, then hand the process to TeleDrive.
#
# The engine (Downloader) is a separate, private repository. Its source is
# cloned here rather than baked into the image, using a read-only deploy key
# supplied as TELEDRIVE_ENGINE_DEPLOY_KEY. That keeps the image free of both
# the engine source and any credential, and lets the key be revoked without
# rebuilding. The checkout lands on the mounted volume so it is cloned once,
# not on every start.
set -eu

ENGINE_DIR="${TELEDRIVE_ENGINE_REPO:-/data/downloader}"
ENGINE_URL="${TELEDRIVE_ENGINE_URL:-git@github.com:Ilham311/Downloader.git}"

prepare_engine() {
    if [ -f "$ENGINE_DIR/bot/__init__.py" ]; then
        echo "music: engine checkout present at $ENGINE_DIR"
        return 0
    fi

    key="${TELEDRIVE_ENGINE_DEPLOY_KEY:-}"
    if [ -z "$key" ]; then
        echo "music: engine not installed and TELEDRIVE_ENGINE_DEPLOY_KEY is unset;" \
             "the autopilot will report unavailable" >&2
        return 0
    fi

    # ssh needs the key as a file with strict permissions; the key itself is
    # never echoed, only its presence.
    mkdir -p /root/.ssh
    printf '%s\n' "$key" > /root/.ssh/engine_key
    chmod 600 /root/.ssh/engine_key
    ssh-keyscan -t rsa,ecdsa,ed25519 github.com >> /root/.ssh/known_hosts 2>/dev/null || true
    export GIT_SSH_COMMAND="ssh -i /root/.ssh/engine_key -o StrictHostKeyChecking=accept-new -o IdentitiesOnly=yes"

    echo "music: cloning engine into $ENGINE_DIR"
    rm -rf "$ENGINE_DIR"
    if git clone --depth 1 --branch "${TELEDRIVE_ENGINE_REF:-main}" \
        "$ENGINE_URL" "$ENGINE_DIR"; then
        rm -rf "$ENGINE_DIR/.git"
        echo "music: engine cloned"
    else
        echo "music: engine clone failed; the autopilot will report unavailable" >&2
    fi
}

prepare_engine

# The engine reads provider credentials from a dotenv file at its checkout
# root. Mount them from the platform's secret store instead of baking them in.
if [ -n "${TELEDRIVE_ENGINE_ENV:-}" ] && [ -f "$TELEDRIVE_ENGINE_ENV" ]; then
    cp "$TELEDRIVE_ENGINE_ENV" "$ENGINE_DIR/.env"
    chmod 600 "$ENGINE_DIR/.env"
    echo "music: loaded engine configuration from TELEDRIVE_ENGINE_ENV"
fi

exec "$@"
