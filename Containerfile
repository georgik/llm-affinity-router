# ---- Build stage: compile the router ----
FROM docker.io/library/rust:1-slim AS build
WORKDIR /src
COPY . .
RUN cargo build --release

# ---- Runtime stage: minimal image ----
# The router speaks plain HTTP to its backends (no TLS client), so no CA
# certificates are needed. Runs as a non-root user.
FROM docker.io/library/debian:stable-slim
RUN useradd --system --uid 1000 --create-home router
COPY --from=build /src/target/release/llm-affinity-router /usr/local/bin/llm-affinity-router
USER router
EXPOSE 30890
ENTRYPOINT ["llm-affinity-router"]