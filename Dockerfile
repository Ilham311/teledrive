# Build stage: TeleDrive (Go), static so the runtime image needs no libc shim.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/teledrive ./cmd/teledrive

# Engine stage: the Downloader checkout is a Python package tree, not a build
# artefact, so it is cloned at a pinned ref rather than vendored here. Keeping
# it a separate stage means the runtime image carries no git metadata.
FROM alpine:3.20 AS engine
ARG ENGINE_REPO=https://github.com/Ilham311/Downloader.git
ARG ENGINE_REF=main
RUN apk add --no-cache git \
    && git clone --depth 1 --branch "$ENGINE_REF" "$ENGINE_REPO" /opt/downloader \
    && rm -rf /opt/downloader/.git

# Provider dependencies: pinned to the engine's own requirements so the two
# cannot drift. tgcrypto and pycryptodome need a C toolchain to build.
FROM python:3.12-slim AS pydeps
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*
COPY --from=engine /opt/downloader/requirements.txt /tmp/requirements.txt
RUN pip install --prefix=/install -r /tmp/requirements.txt

# Runtime stage
FROM python:3.12-slim
ENV DEBIAN_FRONTEND=noninteractive

# ffmpeg: the engine shells out to it for remuxing, loudness and tag work.
# ca-certificates for the providers; tini so signals reach the Go process.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*

COPY --from=pydeps /install /usr/local

WORKDIR /data
COPY --from=build /out/teledrive /usr/local/bin/teledrive
# The sidecar is a script, not part of the Go binary; the resolver looks for it
# next to the executable first.
COPY internal/music/sidecar.py /usr/local/bin/internal/music/sidecar.py
COPY --from=engine /opt/downloader /opt/downloader
COPY docker/entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh \
    && mkdir -p /data/music-work \
    && chown -R 1000:1000 /opt/downloader /data

ENV TELEDRIVE_HOST=0.0.0.0 \
    TELEDRIVE_DB_PATH=/data/teledrive.db \
    TELEDRIVE_ENGINE_REPO=/opt/downloader \
    TELEDRIVE_MUSIC_DIR=/data/music-work \
    TELEDRIVE_MUSIC_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

EXPOSE 8080
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/docker-entrypoint.sh"]
CMD ["teledrive", "server"]
