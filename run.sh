#!/bin/bash
#
# run.sh - MMR's front door: start it, stop it, look at it.
#
# Three ways to run MMR, one command for each:
#
#   ./run.sh start          everything in Docker (IB Gateway + MMR)
#   ./run.sh --no-docker    nothing in a container: the services on this machine,
#                           beside an IB Gateway or TWS you run yourself
#   ./run.sh --hybrid       the services on this machine, IB Gateway in a container
#
# This script decides WHERE things run, checks what that needs, and hands over:
#   - to ./docker.sh for everything that touches a container, and
#   - to scripts/start_services.sh (the engine: setup wizard, paper / live,
#     supervision, the scheduler's job list, the dashboard) for the services.
# It decides nothing about paper or live: --paper, --live and --config are
# handed to the engine exactly as they were typed.
#
# `./run.sh` with nothing after it starts nothing: it prints the help, as
# `./run.sh --help` does.

set -u

MMR_DIR="$(cd "$(dirname "$0")" && pwd)"
ENGINE="$MMR_DIR/scripts/start_services.sh"
DOCKER_SH="$MMR_DIR/docker.sh"
RUN_DIR="$HOME/.local/share/mmr/run"
# Written by the engine when it starts services: "<pid> <host|container>".
LAUNCHER_LOCK="$RUN_DIR/start_mmr.lock"

WHERE=docker            # docker | no-docker | hybrid
COMMAND=""
ASKED_MODE=""           # paper | live, when a flag named one (the engine decides; this is for messages)
CONFIG_GIVEN=""
NEWS=false
ASSUME_YES=false
ENGINE_ARGS=()          # --paper / --live / --config PATH / --news, as typed, in order
COMMAND_ARGS=()

# The MMR container's entrypoint writes ~/.mmr_env; the engine knows the
# container by the same file.
IN_CONTAINER=false
if [ -f "$HOME/.mmr_env" ]; then
    IN_CONTAINER=true
fi

say() { printf '%s\n' "$*"; }
err() { printf '%s\n' "$*" >&2; }

short_usage() {
    err "usage: ./run.sh [start|stop|restart|status|cli|setup|doctor|logs|shell|backup [name]|sync|help]"
    err "                [--no-docker | --hybrid] [--paper | --live] [--config PATH] [--news] [--yes]"
    err "       ./run.sh --help    every command and option, with examples"
}

usage_error() {
    err "run.sh: $1"
    short_usage
    exit 2
}

full_help() {
    cat <<'HELP'
usage: ./run.sh [command] [options]

MMR's front door. With nothing after it, it prints this help; `./run.sh start` starts MMR.

Where MMR runs (pick one; with --no-docker or --hybrid the word `start` can be left out):
  (no option)      Everything in Docker: IB Gateway and MMR, a container each. Start here.
  --no-docker      Nothing in a container: the services here, beside YOUR OWN TWS / IB Gateway. Needs uv.
  --hybrid         The services here, IB Gateway in a container (the developer's mode). Needs uv.

Commands:
  start            Start MMR. Docker: up, wait for healthy, `mmr verify`; a running stack is left as it is.
  stop             Stop it: the services on this machine and the Docker stack (--no-docker / --hybrid: the services only).
  restart          A clean restart (Docker: rebuild, recreate both containers, verify; host: type --live / --config again).
  status           What is running and where: the launcher, the service ports, the gateway port, the containers.
  cli              The interactive CLI, once the services are up (any mode).
  setup            The setup wizard only: writes ~/.config/mmr/trader.yaml.
  doctor           What each way needs and what is missing. Changes nothing; non-zero when the way asked for cannot start.
  logs             Docker: follow the logs of both containers.
  shell            Docker: a shell inside the MMR container.
  backup [name]    Docker: snapshot the databases out of the container volume.
  sync             Docker: copy this checkout's code into the running container.
  help             This help.

Options:
  --paper          Paper trading (the default). Host modes only: in Docker the mode is TRADING_MODE in .env.
  --live           Live trading, real money. Host modes only: in Docker it is refused, with how to change .env.
  --config PATH    Use the trader.yaml at PATH. Host modes only.
  --news           Also bring up the news scraper's container stack.
  --yes            Say yes to this script's own question (it asks before installing uv; nothing is installed silently).
  -h, --help       This help.

Examples:
  ./run.sh start                  # everything in Docker, then `mmr verify`
  ./run.sh --no-docker            # on this machine, beside your own TWS / IB Gateway
  ./run.sh --hybrid --live        # the services here, the gateway in a container, the live account
  ./run.sh doctor --no-docker     # what is missing for that way of running?

The services are started by scripts/start_services.sh and the containers by ./docker.sh; both take their own options.
HELP
}

# Nothing typed: say what there is, and start nothing.
if [ $# -eq 0 ]; then
    full_help
    exit 0
fi

# ── parser ── (tests/test_run_sh.py reads the words of this block and holds
# the help text to them, both ways)
while [ $# -gt 0 ]; do
    case "$1" in
        --no-docker)
            if [ "$WHERE" = hybrid ]; then usage_error "--no-docker and --hybrid are two different ways to run: pick one"; fi
            WHERE=no-docker
            shift
            ;;
        --hybrid)
            if [ "$WHERE" = no-docker ]; then usage_error "--no-docker and --hybrid are two different ways to run: pick one"; fi
            WHERE=hybrid
            shift
            ;;
        --paper|--live)
            ASKED_MODE="${1#--}"
            ENGINE_ARGS+=("$1")
            shift
            ;;
        --config)
            if [ $# -lt 2 ]; then usage_error "--config needs the path of a trader.yaml"; fi
            CONFIG_GIVEN="$2"
            ENGINE_ARGS+=("$1" "$2")
            shift; shift
            ;;
        --news)
            NEWS=true
            shift
            ;;
        --yes)
            ASSUME_YES=true
            shift
            ;;
        -h|--help)
            full_help
            exit 0
            ;;
        start|stop|restart|status|cli|setup|doctor|logs|shell|backup|sync|help)
            if [ -z "$COMMAND" ]; then
                COMMAND="$1"
            else
                COMMAND_ARGS+=("$1")
            fi
            shift
            ;;
        -*)
            usage_error "unknown option: $1"
            ;;
        *)
            if [ -z "$COMMAND" ]; then usage_error "unknown command: $1"; fi
            COMMAND_ARGS+=("$1")
            shift
            ;;
    esac
done
# ── end parser ──

# Options and no command (./run.sh --hybrid): a start.
if [ -z "$COMMAND" ]; then
    COMMAND=start
fi
if [ "$COMMAND" = help ]; then
    full_help
    exit 0
fi

# Only `backup` takes a word of its own (the snapshot's name).
if [ "$COMMAND" = backup ]; then
    if [ "${#COMMAND_ARGS[@]}" -gt 1 ]; then usage_error "backup takes one name at most"; fi
elif [ "${#COMMAND_ARGS[@]}" -gt 0 ]; then
    usage_error "$COMMAND takes no argument: ${COMMAND_ARGS[0]}"
fi

# The file the host modes read, for this script's own look at the gateway's
# host and port. The engine resolves --config itself, against the directory
# the command was typed in, which is why nothing here changes directory.
if [ -n "$CONFIG_GIVEN" ]; then
    case "$CONFIG_GIVEN" in
        /*) CONFIG_FILE="$CONFIG_GIVEN" ;;
        *)  CONFIG_FILE="$PWD/$CONFIG_GIVEN" ;;
    esac
else
    CONFIG_FILE="${TRADER_CONFIG:-$HOME/.config/mmr/trader.yaml}"
fi

# ── helpers ──────────────────────────────────────────────────────────────────

# Is something accepting connections on host $1, port $2? (About a second at
# most; the engine asks the same way.)
port_open() {
    if command -v nc >/dev/null 2>&1; then
        nc -z -w 1 "$1" "$2" >/dev/null 2>&1
    else
        (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null
    fi
}

# The value of the top-level key $1 in the YAML file $2: what follows `key:` on
# its first line, without a trailing comment or surrounding quotes. Nothing
# when the file or the line is not there.
yaml_value() {
    if [ ! -f "$2" ]; then
        return 0
    fi
    grep -E "^$1:" "$2" 2>/dev/null | head -n 1 \
        | sed -E "s/^$1:[[:space:]]*//; s/[[:space:]]+#.*\$//; s/[[:space:]]+\$//; s/^[\"']//; s/[\"']\$//"
}

# The mode .env states for the Docker stack: the value of its last
# TRADING_MODE line, read as the container's entrypoint reads the variable
# (lower case, no blanks). Nothing when there is no file or no line.
env_trading_mode() {
    local line=""
    if [ ! -f "$MMR_DIR/.env" ]; then
        return 0
    fi
    line="$(grep -E '^TRADING_MODE=' "$MMR_DIR/.env" 2>/dev/null | tail -n 1)"
    printf '%s' "${line#TRADING_MODE=}" | tr '[:upper:]' '[:lower:]' | tr -d "[:space:]\"'"
}

# Why the Docker stack cannot start on the mode and account number .env states;
# nothing when it can. The rule is trader_service's (a paper account's number
# starts with "D", a live one's does not) and ./docker.sh asks it before a start
# (account_mode_problem there).
env_account_problem() {
    local mode="" account=""
    mode="$(env_trading_mode)"
    account="$(grep -E '^IB_ACCOUNT=' "$MMR_DIR/.env" 2>/dev/null | tail -n 1 || true)"
    account="$(printf '%s' "${account#IB_ACCOUNT=}" | tr -d "[:space:]\"'")"
    case "${mode:-paper}:$account" in
        paper:|paper:D*|live:) ;;
        paper:*) printf '%s' "TRADING_MODE is paper and IB_ACCOUNT is a live account's number (a paper one starts with D: DU...)" ;;
        live:D*) printf '%s' "TRADING_MODE is live and IB_ACCOUNT is a paper account's number (it starts with D)" ;;
        live:*)  ;;
        *)       printf '%s' "TRADING_MODE has to be paper or live" ;;
    esac
}

# Where the gateway is looked for: GW_HOST, GW_PORT, GW_MODE (and GW_WHY, when
# the mode was read from .env). With --no-docker the gateway is the user's
# own, at the host and port the services will connect to (trader.yaml);
# otherwise it is the gateway container's mapping on this machine (7497
# paper, 7496 live). Which of the two: the flag that was typed; without one,
# for the Docker stack, the mode its .env states (a live stack's gateway is
# on 7496); otherwise paper, the default of a start on this machine.
# `gateway_target host` leaves .env out: where a start on this machine looks.
gateway_target() {
    local stated=""
    GW_MODE="${ASKED_MODE:-paper}"
    GW_WHY=""
    if [ -z "$ASKED_MODE" ] && [ "$WHERE" = docker ] && [ "${1:-}" != host ]; then
        stated="$(env_trading_mode)"
        case "$stated" in
            paper|live)
                GW_MODE="$stated"
                GW_WHY="; .env says TRADING_MODE=$stated"
                ;;
        esac
    fi
    GW_HOST="${IB_SERVER_ADDRESS:-}"
    GW_PORT="${IB_SERVER_PORT:-}"
    if [ "$WHERE" = no-docker ]; then
        if [ -z "$GW_HOST" ]; then GW_HOST="$(yaml_value ib_server_address "$CONFIG_FILE")"; fi
        if [ -z "$GW_PORT" ]; then GW_PORT="$(yaml_value "ib_${GW_MODE}_port" "$CONFIG_FILE")"; fi
    fi
    if [ -z "$GW_HOST" ]; then GW_HOST=127.0.0.1; fi
    case "$GW_PORT" in
        ''|*[!0-9]*)
            if [ "$GW_MODE" = live ]; then GW_PORT=7496; else GW_PORT=7497; fi
            ;;
    esac
}

# The PID of the services' launcher (the engine) running in THIS place, or
# nothing. The run directory is shared between this machine and the MMR
# container (compose mounts ~/.local/share/mmr), so the lock says where it was
# written, and a PID is believed only when that process is the engine.
launcher_pid() {
    local pid="" place="" here=host cmd=""
    if [ "$IN_CONTAINER" = true ]; then here=container; fi
    if [ ! -f "$LAUNCHER_LOCK" ]; then
        return 0
    fi
    read -r pid place < "$LAUNCHER_LOCK" 2>/dev/null || true
    case "$pid" in
        ''|*[!0-9]*) return 0 ;;
    esac
    if [ "$place" != "$here" ]; then
        return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
        return 0
    fi
    if [ -r "/proc/$pid/cmdline" ]; then
        cmd="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null)"
    elif command -v ps >/dev/null 2>&1; then
        cmd="$(ps -p "$pid" -o command= 2>/dev/null)"
    fi
    case "$cmd" in
        *start_services.sh*) printf '%s' "$pid" ;;
    esac
}

# What the lock says after its first line: `launcher_says mode` (paper / live)
# and `launcher_says config` (the trader.yaml), as the engine wrote them when it
# started. Nothing when it does not say (an engine from before 2026-12-22).
launcher_says() {
    sed -n "s/^$1=//p" "$LAUNCHER_LOCK" 2>/dev/null | head -n 1
}

# The flags that restart what the running launcher runs, for the advice: a
# restart takes nothing over by itself.
flags_of_the_running_launcher() {
    local config
    if [ "$(launcher_says mode)" = live ]; then printf ' --live'; fi
    config="$(launcher_says config)"
    if [ -n "$config" ] && [ "$config" != "${TRADER_CONFIG:-$HOME/.config/mmr/trader.yaml}" ]; then
        printf ' --config %q' "$config"
    fi
}

# The names of the service ports that answer on this machine, one a line.
answering_services() {
    local entry port name
    for entry in "42001:trader_service" "42003:data_service" "42005:strategy_service"; do
        port="${entry%%:*}"
        name="${entry##*:}"
        if port_open 127.0.0.1 "$port"; then
            say "$name (port $port)"
        fi
    done
}

# docker or podman, whichever answers - asked, never started. RUNTIME is empty
# when neither does. Never called with --no-docker.
RUNTIME=""
detect_runtime() {
    local candidates="docker podman" name
    RUNTIME=""
    case "${MMR_CONTAINER_RUNTIME:-}" in
        docker|podman) candidates="$MMR_CONTAINER_RUNTIME" ;;
    esac
    for name in $candidates; do
        if command -v "$name" >/dev/null 2>&1 && "$name" info >/dev/null 2>&1; then
            RUNTIME="$name"
            return 0
        fi
    done
    return 0
}

refuse_inside_the_container() {
    err "run.sh $COMMAND: this is the MMR container, and the container itself runs the services: its entrypoint"
    err "started them (scripts/start_services.sh) and restarts any that stops. A second set started from this"
    err "shell would fight the first for the RPC ports and the IB client ids, so nothing was started and nothing"
    err "was stopped. To work with the running services, use the CLI:  mmr   (for example: mmr status)."
    err "To start, stop or restart the stack, use ./run.sh on the machine that hosts this container."
    exit 1
}

# --paper / --live / --config name what the HOST modes start. In Docker the
# account is chosen by .env when the containers are created, so here they are
# refused: ignoring them would start (or leave running) another mode than the
# one that was typed.
refuse_mode_options_in_docker() {
    local env_file="$MMR_DIR/.env" stated="" typed=""
    if [ "${#ENGINE_ARGS[@]}" -eq 0 ]; then
        return 0
    fi
    typed="${ENGINE_ARGS[*]}"
    err "run.sh: $typed does not apply to the Docker stack, so nothing was started."
    if [ -n "$ASKED_MODE" ]; then
        err "  In Docker the trading mode is not chosen on this command line: it is TRADING_MODE in"
        err "  $env_file (paper or live), read when the containers are created."
        if [ -f "$env_file" ]; then
            stated="$(grep -E '^TRADING_MODE=' "$env_file" 2>/dev/null | tail -n 1)"
            err "  That file says now: ${stated:-no TRADING_MODE line (which is paper)}"
        else
            err "  There is no .env yet: the first ./run.sh start asks for the IB login and the mode, and writes it."
        fi
        err "  To run the Docker stack in $ASKED_MODE mode: set TRADING_MODE=$ASKED_MODE (and that account's login) in .env,"
        err "  then ./run.sh restart  - the containers are recreated, which is a new IB login."
    fi
    if [ -n "$CONFIG_GIVEN" ]; then
        err "  --config names the trader.yaml of services started on this machine; the MMR container reads"
        err "  the one in its own ~/.config/mmr."
    fi
    err "  To start on this machine with these options instead:  ./run.sh --hybrid $typed   (or --no-docker)"
    exit 2
}

# uv runs the services in the host modes. Missing: say how to get it; on a
# terminal offer the official installer (default No); --yes accepts. Nothing is
# installed without one of the two.
ensure_uv() {
    local dir answer=""
    if command -v uv >/dev/null 2>&1; then
        return 0
    fi
    for dir in "$HOME/.local/bin" "$HOME/.cargo/bin"; do
        if [ -x "$dir/uv" ]; then
            say "uv is installed at $dir/uv but that directory is not on PATH: using it for this run."
            PATH="$dir:$PATH"
            export PATH
            return 0
        fi
    done
    err "uv is not installed, and the services on this machine are run with it (it also installs the"
    err "Python packages and the Python version the project pins)."
    err "  The official installer:   curl -LsSf https://astral.sh/uv/install.sh | sh"
    err "  With Homebrew:            brew install uv"
    err "  Other ways:               https://docs.astral.sh/uv/getting-started/installation/"
    if [ "$ASSUME_YES" = true ]; then
        say "--yes: running the official installer (curl -LsSf https://astral.sh/uv/install.sh | sh)..."
    elif [ -t 0 ] && [ -t 1 ]; then
        printf 'Run the official installer now? [y/N]: '
        IFS= read -r answer || answer=""
        case "$answer" in
            [Yy]|[Yy][Ee][Ss]) ;;
            *)
                err "Nothing was installed. Install uv, then run this again."
                return 1
                ;;
        esac
    else
        err "Nothing was installed (this is not a terminal, and --yes was not given). Install uv, then run this again."
        return 1
    fi
    if ! command -v curl >/dev/null 2>&1; then
        err "The installer is fetched with curl, which is not installed either. Nothing was installed."
        return 1
    fi
    if ! curl -LsSf https://astral.sh/uv/install.sh | sh; then
        err "The uv installer did not finish. Nothing else was done."
        return 1
    fi
    if command -v uv >/dev/null 2>&1; then
        return 0
    fi
    for dir in "$HOME/.local/bin" "$HOME/.cargo/bin"; do
        if [ -x "$dir/uv" ]; then
            PATH="$dir:$PATH"
            export PATH
            return 0
        fi
    done
    err "The installer ran, but uv is still not to be found. Open a new terminal (so PATH is read again) and run this again."
    return 1
}

# A host start beside services that already answer would be a second set: the
# engine refuses a second launcher in its own place, and this catches the rest
# (the Docker stack's services answer on the same ports of this machine).
refuse_beside_running_services() {
    local running
    running="$(answering_services)"
    if [ -z "$running" ]; then
        return 0
    fi
    err "run.sh: MMR's services already answer on this machine, so a second set was not started:"
    printf '%s\n' "$running" | sed 's/^/    /' >&2
    err "  They are the Docker stack's, or an earlier start on this machine.  ./run.sh status  says which."
    err "  The CLI for them:      ./run.sh cli"
    err "  To stop them first:    ./run.sh stop"
    err "  Left behind by a launcher that was killed? End those processes (python -m trader.<service>) first."
    exit 1
}

# A host start beside a launcher that is already running here - also one that
# is still waiting for its gateway, whose services do not answer yet. The
# engine refuses it too; asked here first, so that nothing is installed or
# synced on the way to a refusal.
refuse_beside_running_launcher() {
    local pid same
    pid="$(launcher_pid)"
    if [ -z "$pid" ]; then
        return 0
    fi
    same="$(flags_of_the_running_launcher)"
    err "run.sh: MMR's services are already being run on this machine (their launcher is PID $pid),"
    err "so a second set was not started."
    err "  The CLI for them:      ./run.sh cli"
    err "  What is running:       ./run.sh status"
    err "  To stop them:          ./run.sh stop"
    err "  A clean restart:       ./run.sh restart --hybrid$same   (or: restart --no-docker$same)"
    exit 1
}

# A restart on this machine starts what its own command line says: no mode flag
# is paper, no --config is the default file. Beside services that run live, or
# on another file, that would end them and start something else - live holdings
# would be left without their executor (2026-12-22). So it is refused, before
# anything is stopped, with both named and the flag to type. It is never
# guessed: a restart chooses neither live nor a file from what the lock says.
refuse_a_restart_that_changes_what_runs() {
    local pid running="" config="" with_config="" with_mode="" ask_mode=false ask_config=false
    pid="$(launcher_pid)"
    if [ -n "$pid" ]; then
        running="$(launcher_says mode)"
        config="$(launcher_says config)"
    elif [ -z "$(answering_services)" ]; then
        return 0                    # nothing runs here: this restart is a start
    fi
    if [ -z "$ASKED_MODE" ] && [ "$running" != paper ]; then ask_mode=true; fi
    if [ -z "$CONFIG_GIVEN" ] && [ -n "$config" ] && [ "$config" != "$CONFIG_FILE" ]; then ask_config=true; fi
    if [ "$ask_mode" = false ] && [ "$ask_config" = false ]; then
        if [ -n "$pid" ] && [ -z "$config" ] && [ -z "$CONFIG_GIVEN" ]; then
            say "The running launcher does not say which trader.yaml it was started with; this restart uses $CONFIG_FILE"
        fi
        return 0
    fi
    err "run.sh: this restart would change what is running, so nothing was stopped and nothing was started."
    if [ "$ask_mode" = true ]; then
        if [ "$running" = live ]; then
            err "  Running now:   live"
        else
            err "  Running now:   services that do not say whether they are paper or live"
        fi
        err "  This restart:  paper (no --paper or --live was typed)"
    fi
    if [ "$ask_config" = true ]; then
        err "  Running now with:   $config"
        err "  This restart with:  $CONFIG_FILE   (no --config was typed)"
        with_config="$(printf ' --config %q' "$config")"
    elif [ -n "$CONFIG_GIVEN" ]; then
        with_config="$(printf ' --config %q' "$CONFIG_GIVEN")"
    fi
    if [ "$ask_mode" = true ]; then
        err "  To restart it live:       ./run.sh restart --$WHERE --live$with_config"
        err "  To start it on paper:     ./run.sh restart --$WHERE --paper$with_config"
    else
        if [ -n "$ASKED_MODE" ]; then with_mode=" --$ASKED_MODE"; fi
        err "  To keep that file:        ./run.sh restart --$WHERE$with_mode$with_config"
        err "  To change to the other:   ./run.sh restart --$WHERE$with_mode$(printf ' --config %q' "$CONFIG_FILE")"
    fi
    exit 1
}

# The Docker stack's services use the same ports of this machine as services
# started here: beside a running launcher it would be a second set too.
refuse_docker_beside_host_services() {
    local pid
    pid="$(launcher_pid)"
    if [ -z "$pid" ]; then
        return 0
    fi
    err "run.sh: MMR's services are already running on this machine (their launcher is PID $pid; they were"
    err "started with --hybrid or --no-docker). The Docker stack would be a second set on the same ports,"
    err "so nothing was started."
    err "  The CLI for them:              ./run.sh cli"
    err "  To move to the Docker stack:   ./run.sh stop   first, then ./run.sh start"
    exit 1
}

# Docker mode needs docker or podman. ./docker.sh finds the one that answers
# (and tries to start one that is installed and not running); with neither
# installed there is nothing for it to find, and the reader is better told
# here what the choices are.
need_a_container_runtime() {
    if command -v docker >/dev/null 2>&1 || command -v podman >/dev/null 2>&1; then
        return 0
    fi
    err "run.sh: neither docker nor podman is installed, and without an option ./run.sh start runs MMR in containers."
    err "  Get Docker Desktop:      https://docker.com/products/docker-desktop   (or: brew install podman)"
    err "  Or run without one:      ./run.sh --no-docker   (the services on this machine, beside your own TWS / IB Gateway)"
    err "  What each way needs:     ./run.sh doctor"
    exit 1
}

# Send the running launcher its own stop signal and wait for it to finish:
# it stops the services in order (strategy, trader, data) and then ends.
# 0 = stopped, 1 = none was running, 2 = still there after the wait.
stop_host_services() {
    local pid waited=0
    pid="$(launcher_pid)"
    if [ -z "$pid" ]; then
        return 1
    fi
    say "Stopping the MMR services on this machine (their launcher is PID $pid)..."
    kill -TERM "$pid" 2>/dev/null || true
    # Asked the way it was found: a launcher that has ended and has not been
    # collected by its parent yet still answers a bare `kill -0`.
    while [ "$(launcher_pid)" = "$pid" ]; do
        if [ "$waited" -ge 40 ]; then
            err "  the launcher (PID $pid) has not ended after ${waited}s. Look at it before anything else: ./run.sh status"
            return 2
        fi
        sleep 1
        waited=$((waited + 1))
    done
    say "  stopped."
    return 0
}

engine() {
    # ${arr[@]+...}: an empty array is "unbound" to bash 3.2 under set -u.
    exec "$ENGINE" "$@" ${ENGINE_ARGS[@]+"${ENGINE_ARGS[@]}"}
}

need_docker_sh() {
    if [ "$WHERE" = no-docker ]; then
        err "run.sh $COMMAND: that is a command for the Docker stack, and --no-docker never calls docker or podman."
        case "$COMMAND" in
            logs) err "  The services' logs on this machine are in ~/.local/share/mmr/logs/." ;;
        esac
        exit 2
    fi
    if [ "$IN_CONTAINER" = true ]; then
        refuse_inside_the_container
    fi
}

# ── commands ─────────────────────────────────────────────────────────────────

# A host start beside the marker ./docker.sh leaves once the Docker stack has
# run here: every service started on this machine would refuse its database
# and crash-loop into the launcher's circuit breaker. Refused before anything
# is installed, stopped or taken down. MMR_ALLOW_HOST_DB=1 is the operator
# saying the host-side databases are the ones he means.
refuse_beside_the_volume_marker() {
    local marker
    marker="$(shadow_marker)"
    if [ -z "$marker" ] || [ "${MMR_ALLOW_HOST_DB:-}" = 1 ]; then
        return 0
    fi
    err "run.sh: nothing was started. The Docker stack has run on this machine, so its databases are in the"
    err "container's volume, and beside this marker every service started here refuses its database:"
    err "    $marker"
    err "  To use the Docker stack:                       ./run.sh start"
    err "  The Docker stack is no longer used here:       delete the marker, then run this again"
    err "  To run here on the host-side databases anyway: MMR_ALLOW_HOST_DB=1 ./run.sh $*"
    exit 1
}

cmd_start() {
    if [ "$IN_CONTAINER" = true ]; then
        refuse_inside_the_container
    fi
    case "$WHERE" in
        docker)
            refuse_mode_options_in_docker
            refuse_docker_beside_host_services
            need_a_container_runtime
            say "Starting MMR in Docker (IB Gateway + MMR, a container each)."
            say "  Other ways: ./run.sh --no-docker (no containers), ./run.sh --hybrid; ./run.sh --help"
            if [ "$NEWS" = true ]; then
                exec "$DOCKER_SH" -n --start
            fi
            exec "$DOCKER_SH" --start
            ;;
        hybrid)
            refuse_beside_running_launcher
            refuse_beside_running_services
            refuse_beside_the_volume_marker --hybrid
            ensure_uv || exit 1
            if [ "$NEWS" = true ]; then ENGINE_ARGS+=(--news); fi
            engine
            ;;
        no-docker)
            if [ "$NEWS" = true ]; then
                usage_error "--news starts the news scraper's containers, and --no-docker never calls docker or podman: leave one of them out"
            fi
            refuse_beside_running_launcher
            refuse_beside_running_services
            refuse_beside_the_volume_marker --no-docker
            ensure_uv || exit 1
            # --inexact: what is missing is installed and nothing is removed. A plain
            # sync is exact - it would uninstall the test and development tools from
            # a checkout that has them (uv sync --all-extras).
            say "Installing the project's Python packages (uv sync)..."
            if ! uv sync --inexact --project "$MMR_DIR"; then
                err "run.sh: uv sync failed, so nothing was started. Its output is above."
                exit 1
            fi
            engine --no-docker
            ;;
    esac
}

cmd_restart() {
    local rc=0
    if [ "$IN_CONTAINER" = true ]; then
        refuse_inside_the_container
    fi
    case "$WHERE" in
        docker)
            refuse_mode_options_in_docker
            refuse_docker_beside_host_services
            need_a_container_runtime
            if [ "$NEWS" = true ]; then
                exec "$DOCKER_SH" -n -g
            fi
            exec "$DOCKER_SH" -g
            ;;
        hybrid|no-docker)
            if [ "$WHERE" = no-docker ] && [ "$NEWS" = true ]; then
                usage_error "--news starts the news scraper's containers, and --no-docker never calls docker or podman: leave one of them out"
            fi
            # --no-docker takes nothing of a container down, so services that answer
            # here and are not a launcher's of this machine (the Docker stack's are
            # mapped to the same ports) would still be running beside the new set:
            # refused as a start is. Asked before anything is installed when no
            # launcher runs here, and again once the launcher has been stopped.
            if [ "$WHERE" = no-docker ] && [ -z "$(launcher_pid)" ]; then
                refuse_beside_running_services
            fi
            refuse_beside_the_volume_marker restart "--$WHERE"
            refuse_a_restart_that_changes_what_runs
            ensure_uv || exit 1
            # The running launcher is ended by its own signal first: it stops its
            # services in order, and its supervisors would restart any service the
            # engine's -g stopped behind its back.
            stop_host_services || rc=$?
            if [ "$rc" -eq 2 ]; then
                exit 1
            fi
            if [ "$WHERE" = no-docker ]; then
                refuse_beside_running_services
                engine --no-docker -g
            fi
            if [ "$NEWS" = true ]; then ENGINE_ARGS+=(--news); fi
            engine -g
            ;;
    esac
}

cmd_stop() {
    local rc=0 stopped_something=false containers="" running=""
    if [ "$IN_CONTAINER" = true ]; then
        refuse_inside_the_container
    fi
    stop_host_services || rc=$?
    case "$rc" in
        0) stopped_something=true ;;
        2) exit 1 ;;
    esac
    if [ "$WHERE" != docker ]; then
        if [ "$stopped_something" != true ]; then
            say "No MMR services launcher is running on this machine: nothing to stop."
            running="$(answering_services)"
            if [ -n "$running" ]; then
                say "MMR's services answer on this machine all the same ($(printf '%s' "$running" | tr '\n' ',' | sed 's/,/, /g'))."
                say "  They are the Docker stack's (./run.sh stop, with no option, takes it down), or were started"
                say "  before the launcher kept a lock: end those with Ctrl-C in their terminal."
            fi
        fi
        if [ "$WHERE" = hybrid ]; then
            say "The IB Gateway container is left as it is (stopping it ends the IB session). To stop it too: ./run.sh stop"
        fi
        exit 0
    fi
    detect_runtime
    if [ -z "$RUNTIME" ]; then
        if [ "$stopped_something" != true ]; then
            say "Nothing to stop: no MMR services launcher is running on this machine, and no container runtime"
            say "(docker / podman) is answering, so there is no Docker stack either."
        fi
        exit 0
    fi
    containers="$("$RUNTIME" ps -a -q --filter "name=mmr[-_]" 2>/dev/null || true)"
    if [ -z "$containers" ]; then
        if [ "$stopped_something" != true ]; then
            say "Nothing to stop: no MMR services launcher is running on this machine and there is no MMR container."
        fi
        exit 0
    fi
    say "Stopping the Docker stack (./docker.sh -d)..."
    exec "$DOCKER_SH" -d
}

cmd_status() {
    local pid entry port name line lines
    if [ "$IN_CONTAINER" = true ]; then
        say "Here:  inside the MMR container (its entrypoint runs the services; use: mmr status)"
    fi
    pid="$(launcher_pid)"
    if [ -n "$pid" ]; then
        say "Services launcher:  running here, PID $pid  (scripts/start_services.sh; ./run.sh stop ends it)"
    else
        say "Services launcher:  not running on this machine"
    fi
    say "Service ports on this machine:"
    for entry in "42001:trader_service" "42003:data_service" "42005:strategy_service" "7424:web dashboard"; do
        port="${entry%%:*}"
        name="${entry##*:}"
        if port_open 127.0.0.1 "$port"; then
            say "  $port  $name: answering"
        else
            say "  $port  $name: closed"
        fi
    done
    gateway_target
    if port_open "$GW_HOST" "$GW_PORT"; then
        say "IB Gateway / TWS:   answering on $GW_HOST:$GW_PORT ($GW_MODE port$GW_WHY)"
    else
        say "IB Gateway / TWS:   nothing listening on $GW_HOST:$GW_PORT ($GW_MODE port$GW_WHY)"
    fi
    if [ "$WHERE" = no-docker ]; then
        say "Containers:         not looked at (--no-docker never calls docker or podman)"
    elif [ "$IN_CONTAINER" != true ]; then
        detect_runtime
        if [ -z "$RUNTIME" ]; then
            say "Containers:         no container runtime (docker / podman) is answering"
        else
            lines="$("$RUNTIME" ps -a --filter "name=mmr[-_]" --format '{{.Names}}: {{.Status}}' 2>/dev/null || true)"
            if [ -z "$lines" ]; then
                say "Containers:         none ($RUNTIME has no MMR container)"
            else
                say "Containers ($RUNTIME):"
                printf '%s\n' "$lines" | while IFS= read -r line; do
                    say "  $line"
                done
            fi
        fi
    fi
    say "Trade-readiness (a live round trip to IB) is a different question:  mmr verify"
    exit 0
}

cmd_cli() {
    if [ "$WHERE" = no-docker ] && [ "$NEWS" = true ]; then
        usage_error "--news starts the news scraper's containers, and --no-docker never calls docker or podman: leave one of them out"
    fi
    if [ "$IN_CONTAINER" != true ]; then
        ensure_uv || exit 1
    fi
    if [ "$NEWS" = true ]; then ENGINE_ARGS+=(--news); fi
    # With --no-docker the engine is told so: it then asks no container runtime
    # where the gateway is, and looks for it where trader.yaml says.
    if [ "$WHERE" = no-docker ]; then
        engine --no-docker --cli
    fi
    engine --cli
}

cmd_setup() {
    engine --setup
}

# The marker ./docker.sh leaves beside the host-side database files once the
# Docker stack has run on this machine (the live databases are then in the
# container's volume). Beside it every service started on this machine refuses
# its database, unless MMR_ALLOW_HOST_DB=1. Prints the marker's path when one
# is beside a database trader.yaml names; nothing otherwise.
shadow_marker() {
    local key path dir
    for key in duckdb_path history_duckdb_path; do
        path="$(yaml_value "$key" "$CONFIG_FILE")"
        if [ -z "$path" ]; then
            path="$HOME/.local/share/mmr/data/mmr.duckdb"
        fi
        case "$path" in
            "~/"*) path="$HOME/${path#??}" ;;
        esac
        dir="${path%/*}"
        if [ -e "$dir/.db_in_container_volume" ]; then
            printf '%s' "$dir/.db_in_container_volume"
            return 0
        fi
    done
    return 0
}

# doctor: what each way of running needs. Reads, asks, changes nothing.
DOCTOR_BLOCKED_DOCKER=""
DOCTOR_BLOCKED_HYBRID=""
DOCTOR_BLOCKED_NODOCKER=""
block() {       # block <docker|hybrid|no-docker> <reason>
    case "$1" in
        docker)    DOCTOR_BLOCKED_DOCKER="${DOCTOR_BLOCKED_DOCKER:+$DOCTOR_BLOCKED_DOCKER; }$2" ;;
        hybrid)    DOCTOR_BLOCKED_HYBRID="${DOCTOR_BLOCKED_HYBRID:+$DOCTOR_BLOCKED_HYBRID; }$2" ;;
        no-docker) DOCTOR_BLOCKED_NODOCKER="${DOCTOR_BLOCKED_NODOCKER:+$DOCTOR_BLOCKED_NODOCKER; }$2" ;;
    esac
}
row() {         # row <mark> <what> <finding>
    printf '  %-8s %-22s %s\n' "$1" "$2" "$3"
}

cmd_doctor() {
    local have_uv=false uv_version="" pin="" found="" running="" gateway_open=false
    local usable_runtime="" installed_runtime="" name compose="" env_file="$MMR_DIR/.env" stated="" problem=""
    local marker="" here_pid=""

    say "MMR doctor - what each way of running needs. Nothing is changed."
    say ""
    say "This machine"
    if [ "$IN_CONTAINER" = true ]; then
        row "note" "where" "inside the MMR container: the services are already run here by its entrypoint"
        block docker "this is the MMR container (start the stack from the machine that hosts it)"
        block hybrid "this is the MMR container (its entrypoint runs the services)"
        block no-docker "this is the MMR container (its entrypoint runs the services)"
    fi
    if [ -d "$HOME/.config/mmr" ]; then
        if [ -f "$CONFIG_FILE" ]; then
            row "ok" "configuration" "$CONFIG_FILE"
        else
            row "MISSING" "configuration" "$CONFIG_FILE is not there (./run.sh setup writes ~/.config/mmr/trader.yaml)"
            block hybrid "the trader.yaml at $CONFIG_FILE does not exist"
            block no-docker "the trader.yaml at $CONFIG_FILE does not exist"
        fi
    else
        row "note" "configuration" "~/.config/mmr is not there yet: the first start creates it (and, on this machine, asks the setup wizard's questions)"
    fi
    here_pid="$(launcher_pid)"
    if [ -n "$here_pid" ] && [ "$IN_CONTAINER" != true ]; then
        row "note" "services launcher" "running on this machine, PID $here_pid (./run.sh status; ./run.sh stop)"
        block docker "MMR's services are already running on this machine (launcher PID $here_pid): ./run.sh stop first"
        block hybrid "MMR's services are already running on this machine (launcher PID $here_pid)"
        block no-docker "MMR's services are already running on this machine (launcher PID $here_pid)"
    fi
    running="$(answering_services)"
    if [ -n "$running" ]; then
        row "note" "service ports" "answering: $(printf '%s' "$running" | tr '\n' ',' | sed 's/,/, /g') - MMR is already running (./run.sh status)"
        if [ "$IN_CONTAINER" != true ]; then
            block hybrid "MMR's services already answer on this machine (./run.sh status; ./run.sh stop)"
            block no-docker "MMR's services already answer on this machine (./run.sh status; ./run.sh stop)"
        fi
    else
        row "ok" "service ports" "42001, 42003, 42005 are free"
    fi
    gateway_target
    if port_open "$GW_HOST" "$GW_PORT"; then
        gateway_open=true
        row "ok" "IB Gateway / TWS" "answering on $GW_HOST:$GW_PORT ($GW_MODE port$GW_WHY)"
    else
        row "note" "IB Gateway / TWS" "nothing listening on $GW_HOST:$GW_PORT ($GW_MODE port$GW_WHY)"
    fi
    # That row is the Docker stack's gateway when .env named the mode. A start on
    # this machine with no --live looks at the paper port whatever .env says, and
    # the two host modes are judged below on what THEY would find.
    if [ "$GW_MODE" != "${ASKED_MODE:-paper}" ]; then
        gateway_target host
        if port_open "$GW_HOST" "$GW_PORT"; then
            gateway_open=true
            row "ok" "IB Gateway / TWS" "answering on $GW_HOST:$GW_PORT ($GW_MODE port: where --hybrid / --no-docker look without --live)"
        else
            gateway_open=false
            row "note" "IB Gateway / TWS" "nothing listening on $GW_HOST:$GW_PORT ($GW_MODE port: where --hybrid / --no-docker look without --live)"
        fi
    fi

    say ""
    say "For the services on this machine (--no-docker, --hybrid)"
    if command -v uv >/dev/null 2>&1; then
        have_uv=true
        uv_version="$(uv --version 2>/dev/null | head -n 1)"
        row "ok" "uv" "${uv_version:-found} ($(command -v uv))"
    else
        row "MISSING" "uv" "not installed. Get it: curl -LsSf https://astral.sh/uv/install.sh | sh   (or: brew install uv)"
        block hybrid "uv is not installed"
        block no-docker "uv is not installed"
    fi
    if [ -f "$MMR_DIR/.python-version" ]; then
        pin="$(head -n 1 "$MMR_DIR/.python-version" | tr -d '[:space:]')"
    fi
    if [ -n "$pin" ]; then
        if [ "$have_uv" = true ]; then
            if found="$(uv python find "$pin" 2>/dev/null)"; then
                found="${found%%$'\n'*}"
                row "ok" "Python $pin" "${found:-found}"
            else
                row "note" "Python $pin" "not on this machine yet: uv downloads it on the first start (uv sync)"
            fi
        else
            row "note" "Python $pin" "the version the project pins; uv installs it, so it is not checked without uv"
        fi
    fi
    marker="$(shadow_marker)"
    if [ -z "$marker" ]; then
        row "ok" "databases" "no Docker-volume marker beside the host-side database files"
    elif [ "${MMR_ALLOW_HOST_DB:-}" = 1 ]; then
        row "note" "databases" "$marker is there (the Docker stack has run on this machine) and MMR_ALLOW_HOST_DB=1 is set: services started here use the host-side databases, which are NOT the container's"
    else
        row "BLOCKED" "databases" "$marker is there: the Docker stack has run on this machine, its databases are in the container's volume, and beside that marker every service started HERE refuses its database and stops. Two ways out: delete the marker once the Docker stack is no longer used on this machine, or set MMR_ALLOW_HOST_DB=1 (the host-side databases, separate from the container's)"
        block hybrid "the Docker-volume marker $marker (delete it when the Docker stack is no longer used here, or set MMR_ALLOW_HOST_DB=1)"
        block no-docker "the Docker-volume marker $marker (delete it when the Docker stack is no longer used here, or set MMR_ALLOW_HOST_DB=1)"
    fi
    if [ "$gateway_open" != true ]; then
        block no-docker "nothing is listening on $GW_HOST:$GW_PORT - start TWS or IB Gateway with its API enabled (paper 7497, live 7496 in TWS; trader.yaml says which port MMR uses), or use --hybrid"
    fi

    say ""
    say "For containers (the default, and the gateway of --hybrid)"
    if [ "$WHERE" = no-docker ]; then
        row "skipped" "docker / podman" "not looked at: --no-docker never calls docker or podman"
    else
        for name in docker podman; do
            if command -v "$name" >/dev/null 2>&1; then
                if [ -z "$installed_runtime" ]; then installed_runtime="$name"; fi
                if "$name" info >/dev/null 2>&1; then
                    row "ok" "$name" "installed and answering"
                    if [ -z "$usable_runtime" ]; then usable_runtime="$name"; fi
                else
                    row "note" "$name" "installed, not running (./docker.sh tries to start it; or start it yourself)"
                fi
            else
                row "-" "$name" "not installed"
            fi
        done
        if [ -z "$installed_runtime" ]; then
            row "MISSING" "container runtime" "neither docker nor podman. Get Docker Desktop: https://docker.com/products/docker-desktop   (or: brew install podman)"
            block docker "neither docker nor podman is installed"
            if [ "$gateway_open" != true ]; then
                block hybrid "no gateway is listening on $GW_HOST:$GW_PORT and neither docker nor podman is installed to run one"
            fi
        else
            name="${usable_runtime:-$installed_runtime}"
            if [ "$name" = docker ]; then
                if docker compose version >/dev/null 2>&1; then compose="docker compose"; fi
            else
                if podman compose version >/dev/null 2>&1; then
                    compose="podman compose"
                elif command -v podman-compose >/dev/null 2>&1; then
                    compose="podman-compose"
                fi
            fi
            if [ -n "$compose" ]; then
                row "ok" "compose" "$compose"
            elif [ -n "$usable_runtime" ]; then
                row "MISSING" "compose" "$name has no compose command. docker: update Docker Desktop / install the compose plugin; podman: pip3 install podman-compose"
                block docker "$name has no compose command"
                if [ "$gateway_open" != true ]; then
                    block hybrid "no gateway is listening on $GW_HOST:$GW_PORT and $name has no compose command to start one"
                fi
            else
                row "note" "compose" "not checked: $name is not running"
            fi
        fi
        if [ -f "$env_file" ]; then
            stated="$(grep -E '^TRADING_MODE=' "$env_file" 2>/dev/null | tail -n 1)"
            problem="$(env_account_problem)"
            if [ -n "$problem" ]; then
                row "WRONG" ".env" "$problem"
                block docker ".env: $problem"
            else
                row "ok" ".env" "present (${stated:-no TRADING_MODE line: paper}) - the gateway container's IB login and mode"
            fi
        else
            row "note" ".env" "not there yet: the first start asks for the IB login and writes it (template: .env.example)"
        fi
    fi

    say ""
    say "Can it start?"
    if [ "$WHERE" = no-docker ]; then
        row "skipped" "./run.sh start" "Docker: not looked at"
        row "skipped" "./run.sh --hybrid" "not looked at"
    else
        if [ -z "$DOCTOR_BLOCKED_DOCKER" ]; then
            row "yes" "./run.sh start" "everything in Docker"
        else
            row "NO" "./run.sh start" "$DOCTOR_BLOCKED_DOCKER"
        fi
        if [ -z "$DOCTOR_BLOCKED_HYBRID" ]; then
            row "yes" "./run.sh --hybrid" "services here, gateway in a container"
        else
            row "NO" "./run.sh --hybrid" "$DOCTOR_BLOCKED_HYBRID"
        fi
    fi
    if [ -z "$DOCTOR_BLOCKED_NODOCKER" ]; then
        row "yes" "./run.sh --no-docker" "services here, your own TWS / IB Gateway"
    else
        row "NO" "./run.sh --no-docker" "$DOCTOR_BLOCKED_NODOCKER"
    fi

    case "$WHERE" in
        docker)    if [ -n "$DOCTOR_BLOCKED_DOCKER" ]; then exit 1; fi ;;
        hybrid)    if [ -n "$DOCTOR_BLOCKED_HYBRID" ]; then exit 1; fi ;;
        no-docker) if [ -n "$DOCTOR_BLOCKED_NODOCKER" ]; then exit 1; fi ;;
    esac
    exit 0
}

case "$COMMAND" in
    start)   cmd_start ;;
    restart) cmd_restart ;;
    stop)    cmd_stop ;;
    status)  cmd_status ;;
    cli)     cmd_cli ;;
    setup)   cmd_setup ;;
    doctor)  cmd_doctor ;;
    logs)    need_docker_sh; exec "$DOCKER_SH" -l ;;
    shell)   need_docker_sh; exec "$DOCKER_SH" -e ;;
    sync)    need_docker_sh; exec "$DOCKER_SH" -s ;;
    backup)
        need_docker_sh
        if [ "${#COMMAND_ARGS[@]}" -gt 0 ]; then
            exec "$DOCKER_SH" -B "${COMMAND_ARGS[0]}"
        fi
        exec "$DOCKER_SH" -B
        ;;
esac
