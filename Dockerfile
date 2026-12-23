FROM python:3.12-slim-bookworm
WORKDIR /home/trader/mmr
ENV container=docker
ENV PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8
ENV DEBIAN_FRONTEND=noninteractive

RUN useradd -m -d /home/trader -s /bin/bash -G sudo trader \
    && mkdir -p /tmp

# System packages (no TWS/VNC/X11 — IB Gateway runs in a separate container).
# Python 3.12 is provided by the python:3.12-slim-bookworm base image.
RUN apt-get update && apt-get install -y --no-install-recommends \
    dialog apt-utils ca-certificates \
    git wget vim dpkg build-essential \
    curl locales-all sudo unzip tmux \
    iproute2 net-tools rsync iputils-ping lnav jq less \
    # required for native Python packages that compile C extensions
    libssl-dev libffi-dev \
    && rm -rf /var/lib/apt/lists/*

# set to New York timezone, can override with docker run -e TZ=Europe/London etc.
ENV TZ=America/New_York
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

# ports: pycron, zmq
EXPOSE 8081

# spin up the directories required
RUN mkdir -p /home/trader/.local/share/mmr/data \
    && mkdir -p /home/trader/.local/share/mmr/logs \
    && mkdir -p /home/trader/.config /home/trader/.tmp /home/trader/.cache /home/trader/.local/bin \
    && chown -R trader:trader /home/trader

RUN touch /home/trader/.hushlogin

# create Python virtualenv (changes rarely — cached layer)
USER trader

ENV HOME=/home/trader
ENV TMPDIR=$HOME/.tmp
ENV PATH=$HOME/.venv/bin:$HOME/.local/bin:$PATH

WORKDIR /home/trader/mmr

RUN python3 -m venv $HOME/.venv

# Copy ONLY requirements.txt first — this layer is cached unless deps change
COPY --chown=trader:trader requirements.txt /home/trader/mmr/requirements.txt

# requirements.txt is an EXPORT of uv.lock (scripts/lock_requirements.sh):
# exact versions plus hashes, so the image runs precisely the set the test
# suite validated. --require-hashes refuses anything not pinned in that file
# and --no-deps stops pip resolving its own additions. Do not hand-edit the
# file; change pyproject.toml and re-run the script.
RUN --mount=type=cache,target=/home/trader/.cache/pip,uid=1000,gid=1000 \
    pip3 install --require-hashes --no-deps -r /home/trader/mmr/requirements.txt

# NOW copy the rest of the source (this layer busts on every code change,
# but everything above is cached)
USER root
COPY --chown=trader:trader ./ /home/trader/mmr/

# Register the mmr package + console entry points (mmr, trader-service, ...)
# defined in pyproject.toml. --no-deps because requirements.txt covered them.
USER trader
RUN pip install --no-deps -e /home/trader/mmr

USER root
# .bash_profile sets env for interactive exec-ins. Services are launched
# by docker-entrypoint.sh — interactive shells must NOT re-launch them or
# they'll collide on ZMQ ports + IB client id.
RUN printf '%s\n' \
    'export HOME=/home/trader' \
    'export PATH="$HOME/.venv/bin:$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin"' \
    'export TMPDIR="$HOME/.tmp"' \
    'export TRADER_CONFIG="$HOME/.config/mmr/trader.yaml"' \
    '' \
    '# Source IB Gateway env vars written by docker-entrypoint.sh' \
    '[ -f "$HOME/.mmr_env" ] && . "$HOME/.mmr_env"' \
    '' \
    'cd $HOME/mmr' \
    > /home/trader/.bash_profile \
    && chown trader:trader /home/trader/.bash_profile

# Pre-populate user config from bundled defaults so TRADER_CONFIG resolves
RUN mkdir -p /home/trader/.config/mmr \
    && cp /home/trader/mmr/config_defaults/*.yaml /home/trader/.config/mmr/ \
    && chown -R trader:trader /home/trader/.config/mmr

RUN chmod +x /home/trader/mmr/scripts/docker-entrypoint.sh

# Drop back to trader for the ENTRYPOINT. The preceding `USER root` blocks
# exist only to write files into /home/trader at build time; without this
# line the entrypoint — and therefore start_services.sh and every service — ran
# as root, while `docker.sh -e` execs in as trader. That uid split meant
# root-owned log files the CLI could not open, which took down the CLI's
# whole logging config (see _drop_unwritable_handlers). Nothing in
# start_services.sh or container_healthcheck.sh needs root, and the DuckDB files
# in the mmr_db_data volume are already trader-owned.
USER trader

WORKDIR /home/trader
ENTRYPOINT ["/home/trader/mmr/scripts/docker-entrypoint.sh"]
