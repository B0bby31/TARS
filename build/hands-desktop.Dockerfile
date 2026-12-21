# syntax=docker/dockerfile:1

# Hands with a screen: the ordinary Hands image plus an X server that is
# also a VNC server, a window manager and a browser. tars-hands starts them
# when HANDS_DESKTOP=true and serves the screen on its view port.
ARG HANDS_IMAGE=ghcr.io/b0bby31/tars/tars-hands:latest
FROM ${HANDS_IMAGE}

USER 0:0

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        chromium \
        fonts-dejavu-core \
        openbox \
        tigervnc-standalone-server \
        xterm \
    && rm -rf /var/lib/apt/lists/*

ENV HANDS_DESKTOP="true" \
    HANDS_VIEW_PORT="8001" \
    # Chromium has no sandbox of its own to set up here: the container
    # drops every capability, and the pod is the boundary.
    CHROMIUM_FLAGS="--no-sandbox --disable-dev-shm-usage --disable-gpu"

USER 1000:1000

EXPOSE 8000 8001
