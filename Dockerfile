# Единый двухстадийный образ iptv-rs (Rust + FFmpeg + libtesseract5 C-FFI rus+eng).
# Используем mirror.gcr.io и ForceIPv4 для быстрой и предсказуемой сборки без троттлинга Docker Hub.

FROM mirror.gcr.io/library/rust:1-slim-trixie AS builder
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get -o Acquire::ForceIPv4=true update && \
    apt-get -o Acquire::ForceIPv4=true install -y --no-install-recommends \
      pkg-config libtesseract-dev clang && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /src
# Кэшируем зависимости Cargo отдельным слоем
COPY rust/Cargo.toml rust/build.rs ./
RUN mkdir -p src && echo 'fn main() {}' > src/main.rs && \
    cargo build --release && \
    rm -rf src target/release/iptv-rs target/release/deps/iptv_rs* target/release/.fingerprint/iptv-rs-*

COPY rust/src ./src
RUN touch src/main.rs && cargo build --release

FROM mirror.gcr.io/library/debian:trixie-slim
ENV DEBIAN_FRONTEND=noninteractive \
    TZ=Europe/Moscow \
    OMP_NUM_THREADS=1 \
    MALLOC_ARENA_MAX=2

RUN apt-get -o Acquire::ForceIPv4=true update && \
    apt-get -o Acquire::ForceIPv4=true install -y --no-install-recommends \
      ca-certificates curl tzdata ffmpeg git openssh-client \
      libtesseract5 tesseract-ocr-rus tesseract-ocr-eng && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /src/target/release/iptv-rs /usr/local/bin/iptv-rs

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD curl -fsS http://127.0.0.1:9191/healthz >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/iptv-rs"]
CMD ["serve"]
