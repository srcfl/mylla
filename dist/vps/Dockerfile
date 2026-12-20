# The server of Mylla (crates/mylla-relay): an iroh relay that keeps nothing. See DEPLOY.md.
#
# Build, from the root of the repository:
#   docker build -f dist/vps/Dockerfile -t mylla-relay .
FROM rust:1.100-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --release --locked -p mylla-relay

# Nothing but the program: it brings the certificates that it trusts with it.
FROM scratch
COPY --from=build /src/target/release/mylla-relay /mylla-relay
ENTRYPOINT ["/mylla-relay"]
