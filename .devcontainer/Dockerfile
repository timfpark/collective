FROM mcr.microsoft.com/devcontainers/javascript-node:5-24-bookworm@sha256:3c8ce4987c62687416c86d803e2bef2a193ed25b370ed4378992c3b154dd65d5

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
    && if ! getent group rustlang >/dev/null; then groupadd --system rustlang; fi \
    && usermod -aG rustlang node \
    && chown -hR root:rustlang "${RUSTUP_HOME}" "${CARGO_HOME}" \
    && chmod -R u+rwX,g+rwX,o-w "${RUSTUP_HOME}" "${CARGO_HOME}" \
    && find "${RUSTUP_HOME}" "${CARGO_HOME}" -type d -exec chmod g+s {} + \
    && test -z "$(find "${RUSTUP_HOME}" "${CARGO_HOME}" ! -type l -perm -0002)" \
    && su - node -c 'rustc --version && cargo --version && rustfmt --version && cargo fmt --version && cargo clippy --version && touch "${RUSTUP_HOME}/.write-check" "${CARGO_HOME}/.write-check" && rm -f "${RUSTUP_HOME}/.write-check" "${CARGO_HOME}/.write-check"' \
    && su -s /bin/sh -c "test ! -w '${RUSTUP_HOME}' && test ! -w '${CARGO_HOME}' && test ! -w '${CARGO_HOME}/bin' && test ! -w '${CARGO_HOME}/bin/cargo' && ! touch '${RUSTUP_HOME}/.write-check' 2>/dev/null && ! touch '${CARGO_HOME}/.write-check' 2>/dev/null && ! touch '${CARGO_HOME}/bin/.write-check' 2>/dev/null" nobody
