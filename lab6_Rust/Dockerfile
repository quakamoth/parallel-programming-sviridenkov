# Сборка и прогон вашего решения.
#   docker build -t pp-lab6-rust .
#   docker run --rm pp-lab6-rust info
FROM rust:1.90-slim-bookworm AS check

# nightly нужен только TSan; setarch применяется при запуске отдельного контейнера,
# поскольку build-песочница Docker запрещает смену personality.
RUN apt-get update \
 && apt-get install -y --no-install-recommends util-linux \
 && rm -rf /var/lib/apt/lists/* \
 && rustup toolchain install nightly --profile minimal --component rust-src

WORKDIR /src
COPY . .
RUN cargo test --release --all-targets \
 && cargo build --release --bin harness

# Целевой образ для обязательной проверки гонок:
#   docker build --target tsan -t pp-lab6-rust-tsan .
#   docker run --rm --security-opt seccomp=unconfined pp-lab6-rust-tsan
FROM check AS tsan
# На nightly 1.102 std тоже нужно собрать с sanitizer ABI; RUSTDOCFLAGS
# синхронизирует ABI rustdoc для doc-тестов.
CMD ["sh", "-c", "exec setarch x86_64 -R env RUSTFLAGS='-Zsanitizer=thread' RUSTDOCFLAGS='-Zsanitizer=thread' cargo +nightly test -Zbuild-std=std,test --target x86_64-unknown-linux-gnu -- --test-threads=1"]

FROM debian:bookworm-slim
COPY --from=check /src/target/release/harness /usr/local/bin/harness
ENTRYPOINT ["harness"]
CMD ["info"]
