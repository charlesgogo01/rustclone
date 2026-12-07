FROM rust:1.96-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /state /data && chown -R 65532:65532 /state /data
COPY --from=build /build/target/release/rustclone /usr/local/bin/rustclone
USER 65532:65532
WORKDIR /state
ENTRYPOINT ["rustclone"]
CMD ["--help"]
