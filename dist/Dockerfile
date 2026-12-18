# A Mylla seed: a device of your own that is always on. It keeps your folders, and answers the
# `mylla send` links that you make on it. It can read what it keeps, so run it where you trust the
# machine. For the relay that devices meet at, which keeps nothing, see dist/vps.
#
# Build:
#   docker build -f dist/Dockerfile -t mylla-seed .
# Run:
#   docker run -d --name mylla-seed -v mylla-data:/data -p 47914:47914 \
#     -e MYLLA_SHARE_URL=https://share.example.com mylla-seed
FROM rust:1.100-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/mylla-core crates/mylla-core
COPY crates/mylla crates/mylla
RUN cargo build --release --locked --bin mylla

FROM alpine:3.21
# A new volume takes the owner of the directory that it is mounted on, so /data has to be mylla's.
RUN apk add --no-cache ca-certificates && adduser -D -u 1000 mylla \
    && mkdir /data && chown mylla:mylla /data
COPY --from=build /src/target/release/mylla /usr/local/bin/mylla
USER mylla
ENV MYLLA_HOME=/data
VOLUME ["/data"]
EXPOSE 47914
ENTRYPOINT ["/usr/local/bin/mylla", "daemon", "--seed", "--share-listen", "0.0.0.0:47914"]
