# syntax=docker/dockerfile:1
FROM rust:1.98-slim AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY frontend ./frontend
RUN cargo build --release

FROM debian:12-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates ffmpeg \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/target/release/seedstream /usr/local/bin/seedstream
EXPOSE 8080
VOLUME /data
ENTRYPOINT ["seedstream"]
CMD ["--bind", "0.0.0.0:8080", "--data-dir", "/data"]
