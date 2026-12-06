FROM mcr.microsoft.com/devcontainers/python:1-3.11-bookworm

# The base image ships an apt source for Yarn whose signing key has rotated,
# which makes every `apt-get update` fail (including the docker-in-docker
# feature install). We don't use Yarn, so remove that source.
RUN grep -rl 'dl.yarnpkg.com' /etc/apt/sources.list.d/ 2>/dev/null | xargs -r rm -f