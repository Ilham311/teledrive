# Build stage
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/teledrive ./cmd/teledrive

# Runtime stage. The music engine (Python sidecar) is external: mount/point
# TELEDRIVE_ENGINE_REPO at a checkout if you enable TELEDRIVE_MUSIC_ENABLED.
FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /data
COPY --from=build /out/teledrive /usr/local/bin/teledrive
# The music sidecar is a script, not part of the Go binary: it must sit next
# to the executable or the engine never starts. Python and the downloader
# checkout are still external — see the README's deploy notes.
COPY internal/music/sidecar.py /usr/local/bin/internal/music/sidecar.py
ENV TELEDRIVE_HOST=0.0.0.0 \
    TELEDRIVE_DB_PATH=/data/teledrive.db
EXPOSE 8080
ENTRYPOINT ["teledrive"]
CMD ["server"]
