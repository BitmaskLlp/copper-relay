FROM rust:1.88-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src/ ./src/
RUN cargo build --locked --release

FROM debian:bookworm-slim
WORKDIR /app
COPY --from=builder /build/target/release/copper-relay /usr/local/bin/copper-relay
EXPOSE 80
ENTRYPOINT ["/usr/local/bin/copper-relay"]
