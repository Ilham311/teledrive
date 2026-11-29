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
ENV TELEDRIVE_HOST=0.0.0.0 \
    TELEDRIVE_DB_PATH=/data/teledrive.db
# No VOLUME instruction: Railway rejects it in favour of its own volumes.
EXPOSE 8080
ENTRYPOINT ["teledrive"]
CMD ["server"]
