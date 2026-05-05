
# Multi-stage build for streamq.
#
# Why multi-stage?
# Stage 1 (builder) uses the full Go toolchain image (~800MB) to compile the
# binary. Stage 2 (runtime) copies only the compiled binary into a minimal
# base image (~5MB). The final image has no compiler, no source code, no Go
# runtime, just the binary and its OS dependencies.
#
# Result: a ~15MB production image instead of an ~800MB one.
# This matters for: faster deploys, smaller attack surface, lower registry
# storage costs.

# Use the official Go image pinned to the same minor version as go.mod (1.22).
# Pinning the minor version (not just "golang:latest") ensures reproducible
# builds, a future Go release won't silently break your CI.
FROM golang:1.22-alpine AS builder

# Install git, required by go mod download to fetch modules from GitHub.
# Alpine images don't include it by default.
RUN apk add --no-cache git

# Set the working directory inside the container.
WORKDIR /app

# Copy dependency manifests first, before the source code.
# Why? Docker caches each layer. If go.mod and go.sum haven't changed,
# Docker reuses the cached "go mod download" layer on subsequent builds,
# even if source files changed. This makes rebuilds significantly faster.
COPY go.mod go.sum ./
RUN go mod download

# Now copy the full source tree.
# This layer only invalidates the cache when source changes, not on every
# go.mod touch.
COPY . .

# Build the binary.
# CGO_ENABLED=0: disable cgo so the binary has no C library dependencies.
#   Required for the scratch/distroless runtime stage — those images have
#   no libc. Also makes the binary fully static and portable.
# GOOS=linux: explicit target OS (important if you're building on macOS/Windows).
# -ldflags="-w -s": strip debug info and symbol table, reducing binary size
#   by ~30%. Tradeoff: you lose some debuggability, which is fine for
#   production images. Keep debug builds without these flags.
# -o /app/streamq: output path for the binary.
RUN CGO_ENABLED=0 GOOS=linux go build \
    -ldflags="-w -s" \
    -o /app/streamq \
    ./main.go

# alpine is a 5MB Linux image. We use it instead of "scratch" (completely
# empty) because:
#   - scratch has no shell, making docker exec debugging impossible
#   - scratch has no CA certificates, so HTTPS calls from the binary would fail
#   - alpine gives us both with only ~5MB overhead
FROM alpine:3.19

# Add CA certificates so outbound HTTPS from the binary works.
# Not strictly needed for streamq v1 (no outbound HTTP), but good practice.
RUN apk add --no-cache ca-certificates

# Run as a non-root user. Running as root inside a container is a security
# risk: if an attacker escapes the container, they land as root on the host.
# Creating a dedicated user with no home directory and no shell is the
# standard mitigation.
RUN addgroup -S streamq && adduser -S -G streamq streamq

WORKDIR /app

# Copy the compiled binary from the builder stage.
# --chown ensures the binary is owned by our non-root user.
COPY --from=builder --chown=streamq:streamq /app/streamq .

# Copy the .env file. In production, prefer injecting secrets via environment
# variables at runtime (Docker -e flags, k8s Secrets) rather than baking
# .env into the image. We include it here for local docker-compose convenience.
COPY --chown=streamq:streamq .env .

# Switch to the non-root user.
USER streamq

# Expose the port the server listens on.
# EXPOSE is documentation. it doesn't actually publish the port. The actual
# port mapping is done in docker-compose.yml or `docker run -p`.
EXPOSE 8080

# Health check: Docker will call this every 30s. If it fails 3 times in a row,
# the container is marked "unhealthy" and docker-compose can restart it.
# We hit the /health endpoint added in api/router.go.
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD wget -qO- http://localhost:8080/health || exit 1

# The entrypoint runs the binary directly (no shell wrapper).
# Using ENTRYPOINT instead of CMD means the binary receives OS signals
# directly, SIGTERM from `docker stop` reaches main.go's signal handler,
# triggering the graceful shutdown we implemented there.
ENTRYPOINT ["./streamq"]
