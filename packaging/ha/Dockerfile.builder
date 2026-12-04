ARG RUST_FROM
FROM ${RUST_FROM}
RUN apt-get update && apt-get install -y --no-install-recommends cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /work
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
ARG PACKAGE_VERSION
ENV GOVEE_CI_TAG=${PACKAGE_VERSION} CARGO_BUILD_JOBS=2
RUN cargo tree --locked --edges normal > /work/dependency-tree.txt \
    && cargo build --locked --release --bin govee \
    && strip /work/target/release/govee \
    && /work/target/release/govee --version
