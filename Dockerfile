FROM rust:1.90-slim-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && touch src/main.rs && cargo fetch --locked
COPY src src
RUN cargo test --locked && cargo build --locked --release
FROM debian:bookworm-slim
COPY --from=build /app/target/release/ripplekv /usr/local/bin/
ENV BIND=0.0.0.0:6379
RUN mkdir /data && chown 10001 /data
USER 10001
ENTRYPOINT ["ripplekv"]
