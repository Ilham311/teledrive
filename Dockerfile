# Build stage: TeleDrive (Go), static so the runtime image needs no libc shim.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/teledrive ./cmd/teledrive

# Provider dependencies: pinned in docker/engine-requirements.txt, a vendored
# copy of the engine's own requirements (the engine repository is private, so
# it cannot be read during a build). tgcrypto and pycryptodome need a C
# toolchain, which stays in this stage.
FROM python:3.12-slim AS pydeps
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*
COPY docker/engine-requirements.txt /tmp/requirements.txt
RUN pip install --prefix=/install -r /tmp/requirements.txt

# Runtime stage
FROM python:3.12-slim
ENV DEBIAN_FRONTEND=noninteractive

# ffmpeg: the engine shells out to it for remuxing, loudness and tag work.
# ca-certificates for the providers, git plus openssh-client to fetch the
# private engine checkout at start, tini so signals reach the Go process.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ffmpeg ca-certificates git openssh-client tini \
    && rm -rf /var/lib/apt/lists/*

COPY --from=pydeps /install /usr/local

WORKDIR /data
COPY --from=build /out/teledrive /usr/local/bin/teledrive
# The sidecar is a script, not part of the Go binary; the resolver looks for it
# next to the executable first.
COPY internal/music/sidecar.py /usr/local/bin/internal/music/sidecar.py
COPY docker/entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh && mkdir -p /data/music-work

ENV TELEDRIVE_HOST=0.0.0.0 \
    TELEDRIVE_DB_PATH=/data/teledrive.db \
    TELEDRIVE_ENGINE_REPO=/data/downloader \
    TELEDRIVE_MUSIC_DIR=/data/music-work \
    TELEDRIVE_MUSIC_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

EXPOSE 8080
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/docker-entrypoint.sh"]
CMD ["teledrive", "server"]
