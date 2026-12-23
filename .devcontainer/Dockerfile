FROM mcr.microsoft.com/devcontainers/javascript-node:5-24-bookworm

# Share the registry across Node versions during the build and in the editor.
ENV NPM_CONFIG_GLOBALCONFIG=/etc/npmrc
RUN printf '%s\n' 'registry=https://packagefeedproxy.microsoft.io/npm/' > /etc/npmrc \
    && npm install --global markdownlint-cli2@0.24.2
