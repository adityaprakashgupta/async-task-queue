# Stage 1: Build (Using Debian Bookworm)
FROM rust:1-slim-bookworm AS builder
WORKDIR /app

# Install musl-tools to allow static linking on Debian
RUN apt-get update && apt-get install -y musl-tools && rm -rf /var/lib/apt/lists/*

# Add the static musl target to the Rust toolchain
RUN rustup target add x86_64-unknown-linux-musl

# Copy the source code
COPY . .

# Force SQLx to use the sqlx-data.json metadata file
ENV SQLX_OFFLINE=true

# Compile release binaries statically targeting musl
RUN cargo build --release --target x86_64-unknown-linux-musl --bin api
RUN cargo build --release --target x86_64-unknown-linux-musl --bin worker

# Stage 2: Scratch (Completely empty runtime image)
FROM scratch
WORKDIR /app

# Copy the statically linked binaries. 
# Notice the path changed to include the specific musl target!
COPY --from=builder /app/target/x86_64-unknown-linux-musl/release/api ./api
COPY --from=builder /app/target/x86_64-unknown-linux-musl/release/worker ./worker

# Copy the environment file and database migrations required at startup
COPY --from=builder /app/.env ./.env
COPY --from=builder /app/migrations ./migrations

CMD ["./api"]