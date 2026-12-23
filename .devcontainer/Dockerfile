FROM mcr.microsoft.com/devcontainers/javascript-node:5-24-bookworm

# Share the registry across Node versions during the build and in the editor.
ENV NPM_CONFIG_GLOBALCONFIG=/etc/npmrc
RUN printf '%s\n' 'registry=https://packagefeedproxy.microsoft.io/npm/' > /etc/npmrc \
    && npm install --global markdownlint-cli2@0.24.2

# Keep RUST_VERSION in sync with rust-toolchain.toml.
ARG RUST_VERSION=1.100.0
ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        curl \
        pkg-config \
    && rm -rf /var/lib/apt/lists/* \
    && curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs -o /tmp/rustup-init.sh \
    && sh /tmp/rustup-init.sh -y \
        --no-modify-path \
        --profile minimal \
        --default-toolchain "${RUST_VERSION}" \
        --component rustfmt,clippy \
    && rm -f /tmp/rustup-init.sh \
    && printf '%s\n' \
        'export RUSTUP_HOME=/usr/local/rustup' \
        'export CARGO_HOME=/usr/local/cargo' \
        'export PATH="/usr/local/cargo/bin:$PATH"' \
        > /etc/profile.d/rust.sh \
    && chmod 0644 /etc/profile.d/rust.sh \
    && chown -R node:node "${RUSTUP_HOME}" "${CARGO_HOME}" \
    && chmod -R a+rwX "${RUSTUP_HOME}" "${CARGO_HOME}" \
    && su - node -c 'rustc --version && cargo --version && rustfmt --version && cargo fmt --version && cargo clippy --version'
