# Base image for the Codespace / dev container.
FROM mcr.microsoft.com/devcontainers/python:1-3.12-bookworm

# The base image ships an apt source for Yarn (a JavaScript tool we don't use).
# Its signing key is no longer valid, so `apt-get update` fails, and that broke
# the Docker-in-Docker and Java features, which run apt-get while installing.
# Removing that one source fixes the build; the Debian sources are untouched.
RUN grep -l "dl.yarnpkg.com" /etc/apt/sources.list.d/* 2>/dev/null | xargs -r rm -f \
    && apt-get update \
    && rm -rf /var/lib/apt/lists/*
