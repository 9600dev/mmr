#!/bin/bash
#
# scripts/start_services.sh — the engine: start MMR services as foreground
# child processes. (It was start_mmr.sh at the repository root
# until 2026-12-20.)
#
# The front door is ./run.sh at the repository root. It calls this script for
# the services on this machine (./run.sh --hybrid, --no-docker, cli, setup);
# the container entrypoint execs it for the services in the container. Its own
# options still work, and what it tells the operator to type is ./run.sh.
#
# Normal mode: starts IB Gateway, waits for connectivity, launches all services
# CLI mode:    verifies services are running, then launches mmr_cli
#

set -e

# The repository root: this script lives in its scripts/ directory.
MMR_DIR="$(cd "$(dirname "$0")/.."; pwd)"
TRADER_CONFIG="${TRADER_CONFIG:-$HOME/.config/mmr/trader.yaml}"
TRADING_MODE=""
# Whether --paper or --live was given on THIS command line (never inherited:
# set here, and by the two flags only). On a first run it decides what the
# setup wizard's mode prompt offers.
MODE_FLAG_GIVEN=false
# The same for --config. A -g beside a running launcher asks both.
CONFIG_FLAG_GIVEN=false
CLI_MODE=false
SETUP_MODE=false
RESTART_ALL=false
DOCKER_MODE=false
# --no-docker: nothing of MMR in a container. The gateway is an IB Gateway or
# TWS the user runs himself; this script then never calls docker, podman or
# ./docker.sh, and starts no service unless that gateway is listening.
NO_DOCKER=false
NEWS_MODE=false
NEWS_DIR="${NEWS_DIR:-$HOME/dev/scraper}"

# PIDs of child service processes
DATA_PID=""
TRADER_PID=""
STRATEGY_PID=""

# ─── Colors ──────────────────────────────────────────────────────────────────
# Enable colors on a TTY, or when FORCE_COLOR=1; disable when NO_COLOR is set.
if [ -n "$NO_COLOR" ]; then
    C_RESET="" C_BOLD="" C_DIM=""
    C_RED="" C_GREEN="" C_YELLOW="" C_BLUE="" C_MAGENTA="" C_CYAN=""
elif [ -t 1 ] || [ "${FORCE_COLOR:-0}" = "1" ]; then
    C_RESET=$'\033[0m'    C_BOLD=$'\033[1m'    C_DIM=$'\033[2m'
    C_RED=$'\033[31m'     C_GREEN=$'\033[32m'  C_YELLOW=$'\033[33m'
    C_BLUE=$'\033[34m'    C_MAGENTA=$'\033[35m' C_CYAN=$'\033[36m'
else
    C_RESET="" C_BOLD="" C_DIM=""
    C_RED="" C_GREEN="" C_YELLOW="" C_BLUE="" C_MAGENTA="" C_CYAN=""
fi

# Output helpers
hdr()   { printf '\n%s━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━%s\n'   "$C_CYAN$C_BOLD" "$C_RESET"
          printf '%s  %s%s\n' "$C_CYAN$C_BOLD" "$1" "$C_RESET"
          printf '%s━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━%s\n\n' "$C_CYAN$C_BOLD" "$C_RESET"; }
info()  { printf '%s%s%s\n' "$C_DIM" "$1" "$C_RESET"; }
step()  { printf '%s›%s %s\n' "$C_CYAN" "$C_RESET" "$1"; }
ok()    { printf '  %s✓%s %s\n' "$C_GREEN" "$C_RESET" "$1"; }
warn()  { printf '  %s!%s %s\n' "$C_YELLOW" "$C_RESET" "$1"; }
fail()  { printf '  %s✗%s %s\n' "$C_RED" "$C_RESET" "$1" >&2; }
kv()    { printf '  %-18s%s%s%s\n' "$1" "$C_BOLD" "$2" "$C_RESET"; }

# Render an API-key status row. Renders one of:
#   ✓ green "set (...XXXX)"     — value present and non-empty
#   ✓ green "set (env override)" — env var set, masking yaml value
#   ✗ red   "not set"           — empty / unset / placeholder
#
# $1 = display label ("Massive (Polygon)")
# $2 = trader.yaml key ("massive_api_key")
# $3 = matching env var name ("MASSIVE_API_KEY")
# $4 = path to trader.yaml (so we can pass $TRADER_CONFIG)
api_key_status() {
    local label="$1" yaml_key="$2" env_var="$3" yaml_file="$4"
    local env_val="${!env_var:-}"
    local yaml_val=""
    if [ -f "$yaml_file" ]; then
        # Find the first matching `key: value` line, strip the key/colon
        # prefix, strip surrounding single or double quotes, strip trailing
        # whitespace. Empty / unset / placeholder ("") values come out as
        # the empty string and render as "not set" below.
        yaml_val=$(
            grep -E "^[[:space:]]*${yaml_key}[[:space:]]*:" "$yaml_file" 2>/dev/null \
                | head -n1 \
                | sed -E "s/^[[:space:]]*${yaml_key}[[:space:]]*:[[:space:]]*//" \
                | sed -E 's/^"//;  s/"$//'                                          \
                | sed -E "s/^'//;  s/'$//"                                          \
                | sed -E 's/[[:space:]]+$//'
        )
    fi

    local status_color status_glyph status_text
    if [ -n "$env_val" ]; then
        status_color="$C_GREEN"
        status_glyph="✓"
        status_text="set via \$$env_var (...${env_val: -4})"
    elif [ -n "$yaml_val" ]; then
        status_color="$C_GREEN"
        status_glyph="✓"
        # Show last 4 chars only — full key in scrollback is a leak hazard.
        if [ ${#yaml_val} -gt 4 ]; then
            status_text="set (...${yaml_val: -4})"
        else
            status_text="set"
        fi
    else
        status_color="$C_RED"
        status_glyph="✗"
        # Make the "not set" diagnostic actionable: the most common gotcha
        # is `MY_KEY=foo` in the user's interactive shell rc instead of
        # `export MY_KEY=foo`. Without `export`, child processes (this
        # script) don't inherit the variable.
        status_text="not set (export \$$env_var or set ${yaml_key} in trader.yaml)"
    fi

    printf "  %-18s%s%s %s%s\n" "$label" "$status_color" "$status_glyph" "$status_text" "$C_RESET"
}

# Print all the data-feed API keys in one block.
#
# Sources, in priority order:
#   1. Exported env var (MASSIVE_API_KEY, TWELVEDATA_API_KEY)
#   2. ~/.config/mmr/secrets.env if it exists (sourced for KEY=VALUE lines).
#      This is a convenient way to keep keys out of trader.yaml (which
#      gets copied around) and out of shell history.
#   3. The matching key in trader.yaml.
print_api_keys() {
    local yaml_file="${1:-$TRADER_CONFIG}"

    # Optionally pull in keys from a sidecar secrets file. We `set -a`
    # so plain KEY=VALUE lines auto-export; this only persists for the
    # life of the function (subshell scoping via the local block above
    # would defeat the purpose, so we accept the export side-effect —
    # children launched after print_api_keys will inherit them too).
    local secrets_file="$HOME/.config/mmr/secrets.env"
    if [ -f "$secrets_file" ]; then
        set -a
        # shellcheck disable=SC1090
        source "$secrets_file"
        set +a
    fi

    printf '  %sData feed API keys%s\n' "$C_DIM" "$C_RESET"
    api_key_status "Massive/Polygon"  "massive_api_key"     "MASSIVE_API_KEY"     "$yaml_file"
    api_key_status "TwelveData"       "twelvedata_api_key"  "TWELVEDATA_API_KEY"  "$yaml_file"
}

# Bring up the sibling news scraper docker stack (~/dev/scraper by default,
# override with NEWS_DIR=...). Used by the `news` skill which talks to
# http://127.0.0.1:8089. Idempotent: scraper/docker.sh -u reuses the
# existing container; `--news -g` does a build → down → up cycle.
#
# We deliberately never invoke `scraper/docker.sh -g` directly from here:
# that command ends with `compose logs -f` and would block this script
# forever, preventing the rest of the MMR boot from running. Build +
# down + up gives the same end-state without tailing.
start_news_stack() {
    if [ "$NEWS_MODE" != true ]; then
        return 0
    fi
    if [ -f "$HOME/.mmr_env" ]; then
        # The news stack lives on the host. If we're inside the MMR
        # container the host's docker socket isn't reachable here.
        warn "--news ignored: running inside MMR container (start news from host)"
        return 0
    fi
    if [ ! -d "$NEWS_DIR" ]; then
        fail "--news: NEWS_DIR=$NEWS_DIR not found"
        info "  clone the scraper repo to ~/dev/scraper, or set NEWS_DIR=/path/to/scraper"
        exit 1
    fi
    if [ ! -x "$NEWS_DIR/docker.sh" ]; then
        fail "--news: $NEWS_DIR/docker.sh not found or not executable"
        exit 1
    fi

    hdr "Starting news scraper stack"
    kv "News dir:" "$NEWS_DIR"

    local rc=0
    if [ "$RESTART_ALL" = true ]; then
        step "Clean rebuild + restart of news stack (-g)..."
        ( cd "$NEWS_DIR" && ./docker.sh -b && ./docker.sh -d && ./docker.sh -u )
        rc=$?
    else
        step "Bringing news stack up (idempotent)..."
        ( cd "$NEWS_DIR" && ./docker.sh -u )
        rc=$?
    fi

    if [ $rc -ne 0 ]; then
        fail "news startup failed (rc=$rc)"
        info "  see $NEWS_DIR/docker.sh, or run there directly:"
        info "    cd $NEWS_DIR && ./docker.sh -g"
        exit $rc
    fi

    ok "news service up — health check: curl http://127.0.0.1:8089/v1/health"
    info "  logs:   (cd $NEWS_DIR && ./docker.sh -l)"
    info "  shell:  (cd $NEWS_DIR && ./docker.sh -e)"
    info "  stop:   (cd $NEWS_DIR && ./docker.sh -d)"
    echo ""
}

# ─── Argument Parsing ────────────────────────────────────────────────────────

while [[ $# -gt 0 ]]; do
  case $1 in
    --paper)
        TRADING_MODE="paper"
        MODE_FLAG_GIVEN=true
        shift
        ;;
    --live)
        TRADING_MODE="live"
        MODE_FLAG_GIVEN=true
        shift
        ;;
    --config)
        # The file named here is the one this script checks, edits and names
        # in its banner. EXPORTED, it is also the one every process launched
        # below reads: the services are started without a --config of their
        # own, and TRADER_CONFIG is what the Container, the risk-limits loader,
        # the dashboard and the CLI all honour first. Assigned to a plain shell
        # variable (as it was), the flag reached the children only when the
        # invoking shell had exported TRADER_CONFIG itself; otherwise the
        # stack ran on ~/.config/mmr/trader.yaml under a banner naming this
        # file. ABSOLUTE, against the invoking directory: this script changes
        # to $MMR_DIR before it launches anything, where a relative name is
        # another file, or none.
        case "$2" in
            /*) TRADER_CONFIG="$2" ;;
            *)  TRADER_CONFIG="$PWD/$2" ;;
        esac
        export TRADER_CONFIG
        CONFIG_FLAG_GIVEN=true
        shift; shift
        ;;
    --cli)
        CLI_MODE=true
        shift
        ;;
    --docker)
        DOCKER_MODE=true
        shift
        ;;
    --no-docker)
        NO_DOCKER=true
        shift
        ;;
    --news)
        # Bring up the news scraper docker stack at $NEWS_DIR. Additive:
        # combines with any other mode (hybrid / --docker / --cli).
        NEWS_MODE=true
        shift
        ;;
    --setup)
        SETUP_MODE=true
        shift
        ;;
    -g|--restart-all)
        # Tear down the entire MMR stack (Python services + IB Gateway
        # container) before starting fresh. Use this when something is
        # wedged and you want a clean slate.
        RESTART_ALL=true
        shift
        ;;
    -h|--help)
        cat <<'USAGE'
usage: start_services.sh [options]

This is the engine behind ./run.sh, the front door at the repository root:
`./run.sh --help` lists the commands most people want (start, stop, restart,
status, cli, setup, doctor ...). The options below are this script's own and
still work when it is run directly as scripts/start_services.sh.

Modes (pick at most one):
  (default)            Hybrid mode — IB Gateway runs in a container, the
                       three Python services (data, trader, strategy) run
                       as child processes on the host via `uv run python`.
                       Best for day-to-day development.
                       (./run.sh --hybrid)

  --docker             All-in-Docker — bring up the full containerized
                       stack via `./docker.sh -u` (IB Gateway + MMR
                       container + services). After it's up, prints how
                       to exec in or tail logs. Best for "just run it"
                       or production-like setups. (./run.sh does more:
                       it waits for healthy and runs `mmr verify`.)

  --no-docker          No containers at all — the three Python services run
                       on the host as in the default mode, beside an IB
                       Gateway or TWS that YOU run, at the host and port
                       trader.yaml states (ib_server_address, ib_paper_port /
                       ib_live_port). Nothing here then calls docker, podman
                       or ./docker.sh. With nothing listening there, no
                       service is started and the output says what to do.
                       Cannot be combined with --docker or --news.
                       (./run.sh --no-docker, which also checks uv first.)

  --cli                CLI-only — verify services are running (locally on
                       127.0.0.1:42001/42003/42005) and launch the
                       interactive `trader.mmr_cli`. Run this in a second
                       terminal once the services are up. (./run.sh cli)

  --setup              Run the interactive setup wizard, write
                       ~/.config/mmr/trader.yaml, then exit. Auto-runs on
                       first launch. (./run.sh setup)

Add-ons (combine with any mode above):
  --news               Also bring up the news scraper container stack
                       (sibling repo, default $HOME/dev/scraper; override
                       with NEWS_DIR=...). Idempotent: reuses the
                       container if it's already running. Combine with
                       `-g` to do a clean rebuild + restart of news.
                       Used by the `news` skill — see skills/news/.

Trading mode (host services only):
  --paper              Paper trading (default)
  --live               Live trading
                       On a first run (no ~/.config/mmr yet) the setup
                       wizard offers the flag's mode at its mode prompt,
                       and the stack is started only in the mode the
                       wizard has just written: `--live` with paper
                       answered (or no flag / `--paper` with live
                       answered) starts nothing, exits 1 and names both
                       modes and the command for each.
  --config <path>      Override trader.yaml location, for this script and
                       for every process it launches
                       (default: $HOME/.config/mmr/trader.yaml)

Lifecycle:
  -g, --restart-all    Clean restart. Behavior depends on mode:
                         hybrid:    SIGINT/KILL leftover host Python
                                    services, `./docker.sh -d` to drop
                                    the IB Gateway container, then bring
                                    everything back up fresh.
                         --docker:  invokes `./docker.sh -g` — rebuild
                                    MMR image, compose down, compose up,
                                    exec into the container.
                       Use when something is wedged or after a code/
                       Dockerfile change. (./run.sh restart [--hybrid |
                       --no-docker]; under --no-docker the gateway is
                       yours and is left as it is.)
  -h, --help           Show this help

Notes:
  Hybrid mode is idempotent: if IB Gateway is already listening on its
  port, the existing container is reused; otherwise it's started via
  `./docker.sh -i` (auto-detects docker vs podman).

  --docker mode is a thin wrapper around `./docker.sh -u`. For build +
  exec, use `./docker.sh -g` directly.
USAGE
        exit 0
        ;;
    *)
        echo "Unknown option: $1"
        echo "Run with --help for usage."
        exit 1
        ;;
  esac
done

# Default to paper if no mode specified
if [ -z "$TRADING_MODE" ]; then
    TRADING_MODE="paper"
fi

export TRADING_MODE

# What this script tells the operator to type to start the services the way
# this invocation would have: the front door, in the mode it was called for.
if [ "$NO_DOCKER" = true ]; then
    START_COMMAND="./run.sh --no-docker"
else
    START_COMMAND="./run.sh --hybrid"
fi

# --no-docker is a promise about this whole invocation: two options that exist
# to start containers cannot be honoured beside it. Said here, before anything
# is read, written or started.
if [ "$NO_DOCKER" = true ] && [ "$DOCKER_MODE" = true ]; then
    echo "Error: --docker (everything in containers) and --no-docker (nothing in a container) were both given: pick one." >&2
    exit 1
fi
if [ "$NO_DOCKER" = true ] && [ "$NEWS_MODE" = true ]; then
    echo "Error: --news starts the news scraper's container stack, and --no-docker never calls docker or podman: leave one of them out." >&2
    exit 1
fi

# ─── One Launcher Per Place ──────────────────────────────────────────────────
#
# A start beside services that another launcher is already running in this
# place is REFUSED, here: before the news stack is brought up, the
# configuration is read, the wizard asks anything or trader.yaml's mode line
# is rewritten. A second set of services would fight the first for the RPC
# ports and the IB client ids, the rewrite would put THIS invocation's mode
# into the file of the running stack, and both launchers would share one run
# directory (pidfiles, the shutdown flag). Inside the MMR container that is
# every start typed by hand: the entrypoint's launcher is running there.
#
# How a running launcher is known: the launcher that goes on to start services
# writes "<its pid> <host|container>" into the lock below (see "Normal Mode"),
# and under it the mode and the trader.yaml it runs with (`mode=`, `config=`).
# The lock is believed only when all of this holds:
#   - it was written in this place. The run directory is shared between the
#     host and the MMR container (compose mounts ~/.local/share/mmr), and a
#     PID means nothing across that line: the container's launcher is PID 1
#     in there, which on the host is another process altogether.
#   - its PID is not this process (the container's launcher is PID 1 again
#     after every restart of the container, and finds its own old lock).
#   - that process is alive, and its command line names this script. A lock
#     left by a launcher that was killed names a PID that is gone, or one that
#     has since been given to something else.
# A PID whose command line cannot be read (no /proc and no `ps`) is not
# believed: a start refused in error is a stack that stays down.
#
# Not asked under --cli, --setup or --docker (they start no service on this
# machine), nor on the host under -g: that is the operator asking for the
# teardown below. In the container -g tears nothing down, so there it is
# refused like any other. One -g on the host IS refused: with no mode flag it
# starts paper and writes that into trader.yaml, so beside a launcher that is
# not known to run paper (or runs another trader.yaml, with no --config typed)
# it would turn a live stack into a paper one. The flag says which is meant.
LAUNCHER_LOCK="$HOME/.local/share/mmr/run/start_mmr.lock"
LAUNCHER_PLACE=host
if [ -f "$HOME/.mmr_env" ]; then
    LAUNCHER_PLACE=container
fi

# The PID of another launcher that is running services in this place; nothing
# when there is none.
other_launcher_pid() {
    local pid="" place="" cmd=""
    if [ ! -f "$LAUNCHER_LOCK" ]; then
        return 0
    fi
    read -r pid place < "$LAUNCHER_LOCK" 2>/dev/null || true
    case "$pid" in
        ''|*[!0-9]*) return 0 ;;
    esac
    if [ "$place" != "$LAUNCHER_PLACE" ] || [ "$pid" = "$$" ]; then
        return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
        return 0
    fi
    if [ -r "/proc/$pid/cmdline" ]; then
        cmd="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"
    elif command -v ps &>/dev/null; then
        cmd="$(ps -p "$pid" -o command= 2>/dev/null || true)"
    fi
    case "$cmd" in
        *start_services.sh*) printf '%s' "$pid" ;;
    esac
    return 0
}

# What the running launcher's lock says of `mode` or `config`; nothing when it
# does not say.
other_launcher_says() {
    sed -n "s/^$1=//p" "$LAUNCHER_LOCK" 2>/dev/null | head -n 1
}

if [ "$CLI_MODE" != true ] && [ "$SETUP_MODE" != true ] && [ "$DOCKER_MODE" != true ]; then
    OTHER_LAUNCHER="$(other_launcher_pid)"
    if [ -n "$OTHER_LAUNCHER" ]; then
        OTHER_MODE="$(other_launcher_says mode)"
        OTHER_CONFIG="$(other_launcher_says config)"
        if [ "$RESTART_ALL" = true ] && [ "$LAUNCHER_PLACE" = host ]; then
            if { [ "$MODE_FLAG_GIVEN" != true ] && [ "$OTHER_MODE" != paper ]; } ||
               { [ "$CONFIG_FLAG_GIVEN" != true ] && [ -n "$OTHER_CONFIG" ] && [ "$OTHER_CONFIG" != "$TRADER_CONFIG" ]; }; then
                fail "This -g would change what is running (launcher PID $OTHER_LAUNCHER), so nothing was stopped and nothing was started."
                info "  Running now:  mode ${OTHER_MODE:-not stated}, configuration ${OTHER_CONFIG:-not stated}"
                info "  This -g:      mode $TRADING_MODE, configuration $TRADER_CONFIG"
                info "  Name what is meant: --live or --paper, and --config PATH when it is not the default file."
                exit 1
            fi
        else
            fail "MMR's services are already being run here by another launcher (PID $OTHER_LAUNCHER). A second set was NOT started; nothing was read, written or stopped."
            info "  A second set would fight the first for the RPC ports (42001, 42003, 42005) and the IB client ids."
            if [ "$LAUNCHER_PLACE" = container ]; then
                info "  This is the MMR container: its entrypoint started the services and restarts any that stops."
                info "    The CLI for them:      mmr   (for example: mmr status)"
                info "    To restart the stack:  ./run.sh restart   on the machine that hosts this container"
            else
                info "    The CLI for them:      ./run.sh cli"
                info "    What is running:       ./run.sh status"
                info "    To stop them:          ./run.sh stop"
                OTHER_FLAGS=""
                if [ "$OTHER_MODE" = live ]; then OTHER_FLAGS=" --live"; fi
                if [ -n "$OTHER_CONFIG" ] && [ "$OTHER_CONFIG" != "$HOME/.config/mmr/trader.yaml" ]; then
                    OTHER_FLAGS="$OTHER_FLAGS$(printf ' --config %q' "$OTHER_CONFIG")"
                fi
                info "    A clean restart:       ./run.sh restart --hybrid$OTHER_FLAGS   (or: restart --no-docker$OTHER_FLAGS)"
            fi
            exit 1
        fi
    fi
fi

# ─── News Add-On (--news) ────────────────────────────────────────────────────
#
# Brought up before the main mode branches so it works in --docker, --cli,
# and hybrid flows alike. No-op when --news wasn't passed.
start_news_stack

# ─── Docker Mode ─────────────────────────────────────────────────────────────
#
# `--docker` is a thin wrapper around `./docker.sh -u`: it brings up the
# full containerized stack (IB Gateway + MMR container + services) and
# leaves the host shell free. We delegate everything — credential prompts,
# runtime detection (docker vs podman), VM RAM check, network cleanup —
# to docker.sh, which already does all of it. After compose returns we
# print a short "what now" footer so the user knows how to drive the
# stack from here.

if [ "$DOCKER_MODE" = true ]; then
    if [ -f "$HOME/.mmr_env" ]; then
        # If somebody runs this script with `--docker` *inside* the MMR
        # container, that's almost certainly a mistake (you'd be asking
        # the container to start its own host-side container stack).
        # Refuse loudly rather than silently doing nothing useful.
        echo "Error: --docker was passed but we're already running inside" >&2
        echo "       the MMR container. Run --docker from the host shell." >&2
        exit 1
    fi
    cd "$MMR_DIR"
    if [ "$RESTART_ALL" = true ]; then
        # `--docker -g` = clean rebuild + restart + exec in. Maps to
        # `./docker.sh -g`, which does: build MMR image -> compose down
        # -> compose up -> exec into the MMR container. After exec the
        # user is inside the container, so we don't print a footer.
        echo ""
        echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        echo "  MMR — Clean rebuild + restart of full container stack"
        echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
        echo ""
        print_api_keys "$TRADER_CONFIG"
        echo ""
        exec ./docker.sh -g
    fi
    # Plain `--docker` = idempotent up. Reuses existing containers when
    # they're healthy. Use `--docker -g` for a forced clean rebuild.
    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  MMR — Starting full stack in containers"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo ""
    print_api_keys "$TRADER_CONFIG"
    echo ""
    ./docker.sh -u
    rc=$?
    if [ $rc -ne 0 ]; then
        echo ""
        echo "docker.sh -u exited with code $rc" >&2
        exit $rc
    fi
    echo ""
    echo "Next steps:"
    echo "  ./run.sh restart             # clean rebuild + restart, then mmr verify"
    echo "  ./docker.sh -e               # shell into the MMR container"
    echo "  ./docker.sh -l               # tail logs from all containers"
    echo "  ./docker.sh -d               # stop and remove all containers"
    echo ""
    exit 0
fi

# ─── Config Setup ────────────────────────────────────────────────────────────

FIRST_RUN=false
if [ ! -d "$HOME/.config/mmr" ]; then
    mkdir -p "$HOME/.config/mmr"
    FIRST_RUN=true
    if [ -d "$MMR_DIR/config_defaults" ]; then
        cp -n "$MMR_DIR"/config_defaults/*.yaml "$HOME/.config/mmr/" 2>/dev/null || true
        echo "Copied default configs to ~/.config/mmr/"
    fi
elif [ ! -f "$TRADER_CONFIG" ] && [ -d "$MMR_DIR/config_defaults" ]; then
    cp -n "$MMR_DIR"/config_defaults/*.yaml "$HOME/.config/mmr/" 2>/dev/null || true
fi

if [ ! -f "$TRADER_CONFIG" ]; then
    fail "config file not found: $TRADER_CONFIG"
    exit 1
fi

# ─── Setup Wizard ─────────────────────────────────────────────────────────────

# ── What the wizard reads and writes ──
#
# The wizard changes a setting by rewriting the line of its key: a line of the
# file that BEGINS with `<key>:` (a comment that names the key, a key nested
# under another and a key that only begins like it are not that line). Three
# helpers hold the reading and the writing, for every key but the mode (whose
# answer is `paper` or `live` and nothing else - see run_setup):
#
#   wizard_value_of  the value the line holds, WHOLE. It used to be the second
#                    word of the line, so Enter at a database path with a space
#                    in it (`/srv/My Disk/mmr.duckdb`) wrote back `/srv/My` and
#                    the next start opened another database file.
#   wizard_write     an answer written LITERALLY over the line. It used to be
#                    put, as typed, into a sed replacement: `a/b` ended the
#                    wizard with a sed error (the earlier answers already
#                    written), and `&` wrote `ib_paper_port: ib_paper_port: 7497`
#                    - a file nothing can read - under "Setup complete".
#   wizard_cannot_hold  why an answer cannot be the value of its key on one
#                    line of the file (empty when it can). Such an answer is
#                    never written: the question is asked again.

# How many lines of the file state the key $1.
wizard_lines_of() {
    grep -c "^$1:" "$TRADER_CONFIG" || true
}

# The value on the line of the key $1: everything after `<key>:`, without the
# blanks around it and without a trailing YAML comment. When the file states the
# key on several lines, the value of each, one a line.
wizard_value_of() {
    local key="$1" lines line value quote inner after out="" found=false blank=$' \t\r'
    lines=$(grep "^$key:" "$TRADER_CONFIG" || true)
    while IFS= read -r line; do
        case "$line" in
            "$key:"*) ;;
            *) continue ;;
        esac
        value="${line#"$key:"}"
        value="${value#"${value%%[!$blank]*}"}"
        case "$value" in
            \'*|\"*)
                # a quoted value ends at its closing quote; what follows it is
                # dropped when it is nothing, or a comment
                quote="${value:0:1}"
                inner="${value:1}"
                case "$inner" in
                    *"$quote"*)
                        after="${inner#*"$quote"}"
                        after="${after#"${after%%[!$blank]*}"}"
                        case "$after" in
                            ''|'#'*) value="${quote}${inner%%"$quote"*}${quote}" ;;
                        esac
                        ;;
                esac
                ;;
            '#'*)
                value=""
                ;;
            *)
                value="${value%%[$blank]#*}"
                ;;
        esac
        value="${value%"${value##*[!$blank]}"}"
        if [ "$found" = true ]; then
            out="$out"$'\n'"$value"
        else
            out="$value"
            found=true
        fi
    done <<< "$lines"
    printf '%s' "$out"
}

# Write `<key>: <text>` ($1, $2) over every line of the file that begins with
# `<key>:`. The text is data from end to end: nothing in it is a pattern, a
# replacement or an escape. Every other line - and whether the file ends in a
# newline - is left as it was. The file as it was before this write is kept in
# trader.yaml.bak until the wizard has finished, as before.
wizard_write() {
    local key="$1" text="$2" line
    cp -p "$TRADER_CONFIG" "${TRADER_CONFIG}.bak" || exit 1
    {
        while IFS= read -r line; do
            case "$line" in
                "$key:"*) line="$key: $text" ;;
            esac
            printf '%s\n' "$line"
        done
        if [ -n "$line" ]; then         # a last line that does not end in a newline
            case "$line" in
                "$key:"*) line="$key: $text" ;;
            esac
            printf '%s' "$line"
        fi
    } < "${TRADER_CONFIG}.bak" > "$TRADER_CONFIG" || exit 1
}

# Why the answer $2 cannot be held on one line of the file as the value of a
# key of kind $1 - printed; nothing when it can. The kinds:
#   port    a whole number from 1 to 65535 (anything else is refused by every
#           service when it starts)
#   apikey  written between single quotes, so it may hold anything but a quote
#   plain   written as typed (a host, an account, a path): it may not begin with
#           a character YAML reads as punctuation, hold a `#` after a space (the
#           rest would be a comment), or a colon followed by a space or at its
#           end (YAML would read a key there), or be `=` or `<<` (two words YAML
#           keeps for itself: a file with one of them as a value does not load)
# and no kind may hold a control character (a tab among them) or one of
# Unicode's own line breaks.
wizard_cannot_hold() {
    local kind="$1" answer="$2" first second
    case "$answer" in
        *[[:cntrl:]]*|*$'\xc2\x85'*|*$'\xe2\x80\xa8'*|*$'\xe2\x80\xa9'*)
            echo "it has a control character in it (a tab, perhaps), and a value is one line of plain text"
            return
            ;;
    esac
    case "$kind" in
        port)
            case "$answer" in
                *[!0-9]*|0*)
                    echo "a port is a whole number from 1 to 65535"
                    return
                    ;;
            esac
            if [ "${#answer}" -gt 5 ] || [ "$answer" -gt 65535 ]; then
                echo "a port is a whole number from 1 to 65535"
            fi
            ;;
        apikey)
            case "$answer" in
                *\'*|*\"*)
                    echo "it has a quote character in it, and the key is written between quotes"
                    ;;
            esac
            ;;
        *)
            first="${answer:0:1}"
            second="${answer:1:1}"
            case ',[]{}#&*!|>%@`'\''"' in
                *"$first"*)
                    echo "it begins with $first, which YAML reads as punctuation and not as part of a value"
                    return
                    ;;
            esac
            case "$first" in
                -|\?|:)
                    if [ -z "$second" ] || [ "$second" = ' ' ]; then
                        echo "it begins with '$first' on its own, which YAML reads as punctuation and not as part of a value"
                        return
                    fi
                    ;;
            esac
            case "$answer" in
                '='|'<<')
                    echo "YAML keeps '$answer' for itself, and a file with it as a value does not load"
                    ;;
                *' #'*)
                    echo "it has a # after a space, and YAML reads the rest of the line as a comment"
                    ;;
                *': '*|*:)
                    echo "it has a colon followed by a space (or ends in a colon), which YAML reads as the end of a key"
                    ;;
            esac
            ;;
    esac
}

# One prompt of the wizard, for every key but the mode.
#   $1 the key   $2 what the prompt asks for   $3 the kind (see wizard_cannot_hold)
#   $4 the wizard's default for a key whose line holds no value ('' = none)
# The prompt offers the value the file has (the API key's masked but for its
# first and last four characters), or the default. Leaves in WIZARD_VALUE what
# the summary shows for the key (the API key: without its quotes).
#
# A key the file has NO line for cannot be written - the wizard rewrites the
# line of a key and never adds one. An answer typed there is not taken: the
# wizard says so and asks again, and Enter goes on. WIZARD_VALUE then says that
# the file does not state the key (for the API key it is empty: not set), in
# place of a value that was never saved. (The answer used to be dropped and
# reported under "Setup complete" as if it had been written.)
#
# The rule: after the prompt the line of the key holds exactly what was typed,
# or - on Enter at a key that has a value - is byte for byte what it was;
# otherwise the question is asked again. Enter at a key whose line holds no
# value writes the wizard's default, where it has one. When the input ends with
# the question open the wizard ends there, status 1.
wizard_ask() {
    local key="$1" label="$2" kind="$3" default="${4:-}"
    local count current prompt answer reason blank=$' \t\r\n\v\f'
    count=$(wizard_lines_of "$key")
    current=$(wizard_value_of "$key")
    if [ "$kind" = apikey ]; then
        current=$(printf '%s' "$current" | tr -d "'\"")
        if [ -n "$current" ]; then
            prompt="$label [${current:0:4}...${current: -4}]: "
        else
            prompt="$label (leave empty to skip): "
        fi
    else
        prompt="$label [${current:-$default}]: "
    fi
    while true; do
        IFS= read -r -p "$prompt" answer || exit 1
        answer="${answer#"${answer%%[!$blank]*}"}"
        answer="${answer%"${answer##*[!$blank]}"}"
        if [ -z "$answer" ]; then
            case "$current" in
                *$'\n'*)
                    if [ "$kind" != apikey ]; then
                        # The file states the key on several lines, with a value
                        # on more than one. What Enter should mean there has
                        # been put to the owner (BUG-201) and is not decided
                        # here: the wizard ends at this prompt with status 1, as
                        # it always has at such a key (it used to be a sed
                        # error), the earlier answers in the file.
                        fail "$key is stated on $count lines of $TRADER_CONFIG, and Enter cannot keep one value there: the wizard ends here. Answers given at the prompts before this one are in the file. Type a value at this prompt to write it on every one of those lines, or leave the file one line for the key."
                        exit 1
                    fi
                    ;;
            esac
            if [ "$count" -eq 0 ]; then
                WIZARD_VALUE="(not stated in the file)"
                if [ "$kind" = apikey ]; then
                    WIZARD_VALUE=""
                fi
            elif [ -z "$current" ] && [ -n "$default" ]; then
                wizard_write "$key" "$default"
                WIZARD_VALUE="$default"
            else
                WIZARD_VALUE="$current"
            fi
            return 0
        fi
        if [ "$count" -eq 0 ]; then
            warn "$TRADER_CONFIG has no $key line, and the wizard never adds one: that answer was not taken and nothing was written. Press Enter to go on, and add a line for $key to the file to set it."
            continue
        fi
        reason=$(wizard_cannot_hold "$kind" "$answer")
        if [ -n "$reason" ]; then
            warn "That answer cannot be written as the value of $key: $reason. Nothing was written - answer again, or press Enter to keep what the file has."
            continue
        fi
        if [ "$kind" = apikey ]; then
            wizard_write "$key" "'$answer'"
        else
            wizard_write "$key" "$answer"
        fi
        WIZARD_VALUE="$answer"
        return 0
    done
}

# $1 (optional, given by the first-run block only): the mode this launcher was
# told to start with --paper / --live. The mode prompt then offers THAT mode as
# its default in place of the file's, so Enter on a first `./run.sh --hybrid --live`
# writes and reports live, the mode the stack is about to be started in. Without
# it - `--setup`, and a first run with no mode flag - the prompt offers the
# file's, as it always did.
#
# WIZARD_MODE is left holding the mode the wizard wrote and reports under
# "Setup complete".
run_setup() {
    local flag_mode="${1:-}"
    hdr "MMR Setup Wizard"
    kv "Config file:" "$TRADER_CONFIG"
    echo ""

    # ── The lines the wizard would rewrite ──
    # Before its first prompt the wizard looks, for each of its eight keys, for
    # the line it would rewrite: a line that begins with `<key>:`. It never adds
    # one, so an answer for a key the file does not state cannot be written.
    # With no trading_mode line it stops here - nothing asked, nothing written,
    # status 1: it used to report the typed mode under "Setup complete" and leave
    # a file with no mode in it. Any other key with no line is named now, takes
    # no answer at its prompt (see wizard_ask) and is named again in the summary.
    local key
    WIZARD_ABSENT=""
    for key in trading_mode ib_server_address ib_paper_account ib_live_account \
               ib_paper_port ib_live_port massive_api_key duckdb_path; do
        if [ "$(wizard_lines_of "$key")" -eq 0 ]; then
            WIZARD_ABSENT="$WIZARD_ABSENT $key"
        fi
    done
    case " $WIZARD_ABSENT " in
        *" trading_mode "*)
            fail "$TRADER_CONFIG has no trading_mode line. The wizard rewrites the line of a key and never adds one, so it could not write the mode: nothing was asked and nothing was written."
            {
                echo "    Add this line to the file (or the same with live), at the start of a line of its own,"
                echo "    and run the wizard again:"
                echo ""
                echo "        trading_mode: paper"
                echo ""
            } >&2
            exit 1
            ;;
    esac
    for key in $WIZARD_ABSENT; do
        warn "$TRADER_CONFIG has no $key line. The wizard never adds a line: it takes no answer for $key, and the built-in default applies until the file states it."
    done
    if [ -n "$WIZARD_ABSENT" ]; then
        echo ""
    fi

    # ── Trading Mode ──
    local current_mode
    current_mode=$(grep '^trading_mode:' "$TRADER_CONFIG" | awk '{print $2}')
    local offered_mode="${flag_mode:-$current_mode}"
    echo "Trading mode determines which IB account and port are used."
    # The wizard accepts `paper` or `live` here and nothing else. The answer
    # is read whole (no backslash is taken out of it), the blanks around it
    # are dropped, and it is lowered: `paper` and `live` in any casing are
    # written, lower-case. Any other word - one that only begins like a mode,
    # `~` or `null` (how YAML writes "no value"), a typing error - is never
    # written: the wizard says so and asks again. Enter stands for the mode
    # offered: the launcher's flag on a first run that was given one (above),
    # and otherwise what the file's own line holds - kept (lower-case) when
    # that is paper or live, `paper` when the line holds nothing, and no answer
    # at all when it holds anything else. Nothing is written before the answer
    # has been accepted,
    # and when the input ends with the question still open the wizard ends
    # here, status 1, with the file as it was.
    local blank=$' \t\r\n\v\f' answer
    while true; do
        IFS= read -r -p "Trading mode (paper/live) [${offered_mode:-paper}]: " answer || exit 1
        answer="${answer#"${answer%%[!$blank]*}"}"
        answer="${answer%"${answer##*[!$blank]}"}"
        mode="${answer:-${offered_mode:-paper}}"
        mode="${mode#"${mode%%[!$blank]*}"}"
        mode="${mode%"${mode##*[!$blank]}"}"
        mode=$(printf '%s' "$mode" | LC_ALL=C tr '[:upper:]' '[:lower:]')
        case "$mode" in
            paper|live)
                break
                ;;
        esac
        if [ -n "$answer" ]; then
            warn "'$answer' is not a trading mode: the wizard accepts paper or live and nothing else. Nothing was written - answer paper or live."
        else
            warn "Enter keeps the mode the file has, and its trading_mode line holds '$current_mode', which is not a trading mode. Nothing was written - answer paper or live."
        fi
    done
    sed -i.bak "s/^trading_mode:.*/trading_mode: ${mode}/" "$TRADER_CONFIG"
    WIZARD_MODE="$mode"

    # ── IB Gateway Connection ──
    # Every prompt from here on is `wizard_ask` (above): an answer is written
    # exactly as typed or asked for again, and Enter at a key that has a value
    # changes nothing.
    echo ""
    echo "IB Gateway connection settings."
    echo "If running IB Gateway locally, the defaults are usually correct."
    echo ""

    wizard_ask ib_server_address "IB Gateway host" plain 127.0.0.1
    ib_host="$WIZARD_VALUE"

    # ── IB Accounts ──
    echo ""
    echo "IB account numbers. Paper accounts start with 'DU', live with 'U'."
    echo "You can find these in TWS/Gateway under Account > Account Number."
    echo ""

    wizard_ask ib_paper_account "Paper trading account" plain
    paper_acct="$WIZARD_VALUE"

    wizard_ask ib_live_account "Live trading account (leave empty to skip)" plain
    live_acct="$WIZARD_VALUE"

    # ── IB Ports ──
    echo ""
    echo "IB Gateway API ports. Defaults: 7497 (paper), 7496 (live)."
    echo "Docker maps container 4003→host 7496 (live) and 4004→host 7497 (paper)."
    echo "Use the host-side ports (7496 / 7497) here."
    echo ""

    wizard_ask ib_paper_port "Paper trading port" port 7497
    paper_port="$WIZARD_VALUE"

    wizard_ask ib_live_port "Live trading port" port 7496
    live_port="$WIZARD_VALUE"

    # ── Massive API Key ──
    echo ""
    echo "Massive.com (Polygon.io) API key for US market data."
    echo "Required for: ideas scanner, historical data downloads, news, fundamentals."
    echo "Get one at: https://massive.com or https://polygon.io"
    echo ""

    # (Enter never writes this key; an answer is written between single quotes.)
    wizard_ask massive_api_key "Massive/Polygon API key" apikey
    api_key="$WIZARD_VALUE"

    # ── DuckDB Path ──
    echo ""
    wizard_ask duckdb_path "DuckDB storage path" plain '~/.local/share/mmr/data/mmr.duckdb'
    db_path="$WIZARD_VALUE"

    # ── Cleanup sed backups ──
    rm -f "${TRADER_CONFIG}.bak"

    hdr "Setup complete"
    kv "Config saved to:" "$TRADER_CONFIG"
    kv "Trading mode:"    "$mode"
    kv "IB Gateway:"      "$ib_host (paper:$paper_port / live:$live_port)"
    kv "Paper account:"   "$paper_acct"
    if [ -n "$live_acct" ] && [ "$live_acct" != "''" ]; then
        kv "Live account:" "$live_acct"
    fi
    if [ -n "$api_key" ]; then
        kv "Massive API key:" "configured"
    else
        kv "Massive API key:" "not set (US scanning/data disabled)"
    fi
    kv "DuckDB:"          "$db_path"
    for key in $WIZARD_ABSENT; do
        warn "$key is not stated in the file: nothing was written for it, and the built-in default applies."
    done
    echo ""
    info "Run again anytime with: ./run.sh setup"
    echo ""
}

# Auto-trigger setup on first run (non-Docker), or if --setup flag
if [ "$SETUP_MODE" = true ]; then
    run_setup
    exit 0
fi

if [ "$FIRST_RUN" = true ] && [ ! -f "$HOME/.mmr_env" ]; then
    echo ""
    echo "First run detected. Running setup wizard..."
    echo "(You can re-run this later with: ./run.sh setup)"
    if [ "$MODE_FLAG_GIVEN" = true ]; then
        run_setup "$TRADING_MODE"
    else
        run_setup
    fi
    # The stack is started in the mode the wizard has just written and reported,
    # or not at all. Everything below starts it in THIS launcher's mode - its
    # flag, or paper when it has none - and writes that mode over the wizard's
    # line: `--live` with paper answered used to start every service live under
    # a summary that said paper (and no flag with live answered, paper). When
    # the two differ nothing is started and the file keeps the wizard's answer.
    # The configuration directory exists by now, so either command named below
    # is an ordinary start, not another first run.
    if [ "$WIZARD_MODE" != "$TRADING_MODE" ]; then
        if [ "$MODE_FLAG_GIVEN" = true ]; then
            launcher_mode_from="its --${TRADING_MODE} flag"
        else
            launcher_mode_from="no --paper or --live flag was given, and paper is the default"
        fi
        config_flag=""
        if [ "$TRADER_CONFIG" != "$HOME/.config/mmr/trader.yaml" ]; then
            config_flag=" --config $(printf '%q' "$TRADER_CONFIG")"
        fi
        fail "The setup wizard wrote trading_mode: ${WIZARD_MODE}, and this launcher would start the stack in ${TRADING_MODE} mode (${launcher_mode_from}). Nothing was started."
        {
            echo "    $TRADER_CONFIG keeps what the wizard wrote (trading_mode: ${WIZARD_MODE})."
            echo "    To start in ${WIZARD_MODE} mode:  ${START_COMMAND} --${WIZARD_MODE}${config_flag}"
            echo "    To start in ${TRADING_MODE} mode:  ${START_COMMAND} --${TRADING_MODE}${config_flag}"
        } >&2
        exit 1
    fi
    # The services are started on a yes and on nothing else: Enter, `y` or `yes`
    # in any casing. `n` or `no` in any casing declines. Any other answer is not
    # taken for a yes - the launcher says which answers it understands and asks
    # again, as often as it takes. (The answer used to be compared with `n`, `N`
    # and `no` only, and everything else fell through to the start: `No`, `NO`,
    # `nope`, `q` and any slip of the hand started the stack - on the live
    # account under --live.) When the input ends with the question still open
    # nothing is started and the status is 1.
    start_blank=$' \t\r\n\v\f'
    while true; do
        IFS= read -r -p "Start services now? [Y/n]: " start_now || exit 1
        start_now="${start_now#"${start_now%%[!$start_blank]*}"}"
        start_now="${start_now%"${start_now##*[!$start_blank]}"}"
        case "$start_now" in
            ''|[Yy]|[Yy][Ee][Ss])
                break
                ;;
            [Nn]|[Nn][Oo])
                echo "Exiting. Start services later with: ${START_COMMAND}"
                exit 0
                ;;
        esac
        warn "'$start_now' is neither a yes nor a no. Nothing was started - answer y or yes (or press Enter) to start the services, n or no to leave them stopped."
    done
fi

# ─── Docker Detection ──────────────────────────────────────────────────────

# Source Docker env vars if running inside the MMR container
if [ -f "$HOME/.mmr_env" ]; then
    source "$HOME/.mmr_env"
fi

IN_DOCKER=false
if [ -f "$HOME/.mmr_env" ]; then
    # .mmr_env is written by docker-entrypoint.sh — its presence means we're in the container
    IN_DOCKER=true
fi

# Use 'uv run python' locally, 'python3' in Docker (no uv installed)
if [ "$IN_DOCKER" = true ]; then
    PY="python3"
else
    PY="uv run python"
fi

# ─── Container Runtime Detection ────────────────────────────────────────────
#
# We delegate all container actions to ./docker.sh, which already auto-detects
# docker vs podman. But for the lightweight "is the container running?" probe
# in CLI mode and for the log-hint message, we need to know which compose
# command exists on this machine. Mirror docker.sh's selection logic but stay
# silent — if neither runtime is available we just leave RUNTIME / COMPOSE
# empty and the probe falls back to "not detected".
RUNTIME=""
COMPOSE=""
# Not under --no-docker: no runtime is asked anything there, so every probe
# below that would use one falls back to "not detected".
if [ "$IN_DOCKER" != true ] && [ "$NO_DOCKER" != true ]; then
    if command -v docker &>/dev/null && docker info &>/dev/null; then
        RUNTIME=docker
        COMPOSE="docker compose"
    elif command -v podman &>/dev/null && podman info &>/dev/null; then
        RUNTIME=podman
        if podman compose version &>/dev/null; then
            COMPOSE="podman compose"
        elif command -v podman-compose &>/dev/null; then
            COMPOSE="podman-compose"
        fi
    fi
fi

# ─── Apply Trading Mode ─────────────────────────────────────────────────────

# IB_SERVER_ADDRESS and IB_SERVER_PORT may already be set by .mmr_env (Docker)
# Fall back to localhost defaults for non-Docker
IB_HOST="${IB_SERVER_ADDRESS:-127.0.0.1}"

if [ -n "$IB_SERVER_PORT" ]; then
    IB_PORT="$IB_SERVER_PORT"
elif [ "$TRADING_MODE" = "live" ]; then
    IB_PORT=7496
else
    IB_PORT=7497
fi

# --no-docker: the gateway is the user's own, so it is looked for where the
# services will connect - the host and the port of this mode that the file
# states - and not where the gateway CONTAINER is mapped on this machine (a
# standalone IB Gateway listens on 4002 / 4001, TWS on 7497 / 7496). Only
# where this script looks, waits and probes changes: nothing is exported, and
# the services read the file themselves, as they always did. A variable the
# invoking shell set (IB_SERVER_ADDRESS, IB_SERVER_PORT) still decides, and a
# key the file does not state, or states as something that is not a port,
# leaves the default above.
if [ "$NO_DOCKER" = true ] && [ "$IN_DOCKER" != true ]; then
    if [ -z "${IB_SERVER_ADDRESS:-}" ]; then
        NO_DOCKER_HOST="$(wizard_value_of ib_server_address)"
        NO_DOCKER_HOST="${NO_DOCKER_HOST%%$'\n'*}"
        case "$NO_DOCKER_HOST" in
            ''|*[[:space:]]*|\'*|\"*) ;;
            *) IB_HOST="$NO_DOCKER_HOST" ;;
        esac
    fi
    if [ -z "${IB_SERVER_PORT:-}" ]; then
        NO_DOCKER_PORT="$(wizard_value_of "ib_${TRADING_MODE}_port")"
        NO_DOCKER_PORT="${NO_DOCKER_PORT%%$'\n'*}"
        case "$NO_DOCKER_PORT" in
            ''|*[!0-9]*|0*) ;;
            *) IB_PORT="$NO_DOCKER_PORT" ;;
        esac
    fi
fi

# Update trader.yaml so Python config picks up the mode.
#
# Not under --cli. That invocation launches no service: it is what the banner
# below tells the operator to run in a second terminal, beside a stack that is
# already up. Rewriting the line there put this script's mode - with no flag,
# the default, paper - into the file of a LIVE stack, and the file's mode is
# what a service started later without TRADING_MODE believes. The CLI itself
# is still handed TRADING_MODE, exactly as before; only the file is left alone.
if [ "$CLI_MODE" != true ]; then
    sed -i.bak "s/^trading_mode:.*/trading_mode: ${TRADING_MODE}/" "$TRADER_CONFIG"
    rm -f "${TRADER_CONFIG}.bak"
fi

# ─── Helper Functions ────────────────────────────────────────────────────────

# Portable TCP-port probe with a ~1s budget.
#
# The previous version used `timeout 1 bash -c '...'` which silently broke on
# stock macOS (GNU `timeout` isn't shipped, so the call returns 127 / "command
# not found", `check_tcp_port` always reports "closed", and the IB-Gateway
# readiness wait times out even when the gateway is happily listening). Now:
#   1. Prefer `nc -z -w 1` (BSD/GNU netcat both support `-w`; ships with macOS
#      and most Linux distros).
#   2. Fall back to bash's `/dev/tcp` builtin. For a localhost target the
#      kernel returns ECONNREFUSED instantly, so the lack of an explicit
#      timeout is fine; for a firewalled remote host the call may block for
#      the kernel default (~75s) but that's still better than always-false.
check_tcp_port() {
    local host=$1 port=$2
    if command -v nc &>/dev/null; then
        nc -z -w 1 "$host" "$port" &>/dev/null
    else
        (exec 3<>"/dev/tcp/$host/$port") 2>/dev/null
    fi
}

# ─── Supervision ─────────────────────────────────────────────────────────────

# Per-service restart supervision (A5). Previously a lone service crash left
# a half-dead stack: the container stayed "Up" (or the host session kept
# running) with, say, strategy_service — the trading brain — gone until a
# human noticed. Each long-lived service now runs under supervise():
#   - unexpected exit  -> restart with bounded backoff (5s doubling to 60s,
#     reset after 5 minutes of clean uptime)
#   - 5 rapid deaths   -> circuit breaker: stop restarting and bring the
#     whole stack down with exit code 42 so docker-compose's
#     `restart: unless-stopped` recreates a clean container (a service that
#     can't hold itself up needs a clean slate, not restart #6). That is for
#     the TRADING services (data/trader/strategy). For the side services
#     (pycron, web_dashboard) the breaker only stops restarting that one
#     service — see "Wait for Supervisors" at the end of this file.
#   - deliberate shutdown (cleanup touches $SHUTDOWN_FLAG) -> no restart
RUN_DIR="$HOME/.local/share/mmr/run"
SHUTDOWN_FLAG="$RUN_DIR/start_mmr.shutdown"
SUPERVISED_MODE=false
REPORT_PID=""
REPORT_SUP_PID=""
TRIGGER_SUP_PID=""
CLEANUP_EXIT_CODE=0

supervise() {
    # usage: supervise <name> <command...>   (run in the background: `... &`)
    local name="$1"; shift
    local backoff=5 restarts=0 started uptime rc child
    while true; do
        "$@" &
        child=$!
        echo "$child" > "$RUN_DIR/$name.pid"
        started=$(date +%s)
        rc=0
        wait "$child" || rc=$?   # `|| rc=$?` keeps set -e from killing the loop
        rm -f "$RUN_DIR/$name.pid"
        if [ -f "$SHUTDOWN_FLAG" ]; then
            exit 0
        fi
        uptime=$(( $(date +%s) - started ))
        if [ "$uptime" -ge 300 ]; then
            backoff=5
            restarts=0
        fi
        restarts=$((restarts + 1))
        if [ "$restarts" -ge 5 ]; then
            echo "[supervise] $name: $restarts rapid exits (last rc=$rc) — circuit breaker" >&2
            echo "rc=$rc restarts=$restarts" > "$RUN_DIR/$name.breaker"
            exit 42
        fi
        echo "[supervise] $name exited rc=$rc after ${uptime}s — restart #$restarts in ${backoff}s" >&2
        sleep "$backoff"
        backoff=$((backoff * 2))
        [ "$backoff" -gt 60 ] && backoff=60
    done
}

_svc_pid() {
    cat "$RUN_DIR/$1.pid" 2>/dev/null || true
}

# ─── Signal Handling ─────────────────────────────────────────────────────────

cleanup() {
    echo ""
    step "Shutting down services..."
    # Stop supervisors from restarting anything we're about to kill. Only
    # read the pidfiles when THIS process launched the services — in CLI
    # mode the pidfiles belong to another session's live stack.
    if [ "$SUPERVISED_MODE" = true ]; then
        touch "$SHUTDOWN_FLAG" 2>/dev/null || true
        STRATEGY_PID=$(_svc_pid strategy_service)
        TRADER_PID=$(_svc_pid trader_service)
        DATA_PID=$(_svc_pid data_service)
        WEB_PID=$(_svc_pid web_dashboard)
        REPORT_PID=$(_svc_pid report_worker)
        PYCRON_PID=$(_svc_pid pycron)
        TRIGGER_PID=$(_svc_pid trigger_service)
    fi
    # Send SIGINT first (services handle it gracefully)
    for pid in $STRATEGY_PID $TRADER_PID $DATA_PID; do
        if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
            kill -INT "$pid" 2>/dev/null || true
        fi
    done
    # Give them up to 10 seconds to exit gracefully
    WAIT=0
    while [ $WAIT -lt 10 ]; do
        ALL_DONE=true
        for pid in $STRATEGY_PID $TRADER_PID $DATA_PID; do
            if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
                ALL_DONE=false
            fi
        done
        if [ "$ALL_DONE" = true ]; then
            break
        fi
        sleep 1
        WAIT=$((WAIT + 1))
    done
    # Force kill anything still alive
    for pid in $STRATEGY_PID $TRADER_PID $DATA_PID; do
        if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
            warn "force killing PID $pid"
            kill -9 "$pid" 2>/dev/null || true
        fi
    done
    # Side services + supervisor loops (supervisors exit on their own once
    # the shutdown flag is up; kill covers ones parked in `sleep backoff`).
    for pid in $WEB_PID $PYCRON_PID $REPORT_PID $REPORT_SUP_PID $TRIGGER_PID $TRIGGER_SUP_PID \
               $DATA_SUP_PID $TRADER_SUP_PID $STRATEGY_SUP_PID $WEB_SUP_PID $PYCRON_SUP_PID; do
        if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
            kill "$pid" 2>/dev/null || true
        fi
    done
    wait 2>/dev/null || true
    ok "all services stopped"
    exit "$CLEANUP_EXIT_CODE"
}

trap cleanup SIGINT SIGTERM

# ─── CLI Mode ────────────────────────────────────────────────────────────────

if [ "$CLI_MODE" = true ]; then
    hdr "MMR CLI Mode"

    # Check IB Gateway container is running. We try two independent signals:
    #   1. Native runtime probe (`docker ps` / `podman ps` filtered by name).
    #      Avoids `compose ps <service>` because podman-compose doesn't accept
    #      a service argument, and we don't want to special-case it.
    #   2. TCP port probe — covers the case where the gateway was started by
    #      something other than this stack (or both runtimes are absent).
    # Either signal alone is enough to call it "running".
    IB_GW_RUNNING=false
    if [ -n "$RUNTIME" ] && $RUNTIME ps --filter "name=mmr[-_]ib-gateway" --format '{{.Names}}' 2>/dev/null | grep -q '.'; then
        IB_GW_RUNNING=true
    elif check_tcp_port "$IB_HOST" "$IB_PORT"; then
        IB_GW_RUNNING=true
    fi
    if [ "$IB_GW_RUNNING" = true ]; then
        ok "IB Gateway: running ($IB_HOST:$IB_PORT)"
    else
        warn "IB Gateway: not detected (container may not be running)"
    fi

    # Check services are reachable via TCP
    SERVICES_OK=true
    for port_info in "42001:trader_service" "42003:data_service" "42005:strategy_service"; do
        port="${port_info%%:*}"
        name="${port_info##*:}"
        if check_tcp_port 127.0.0.1 "$port"; then
            ok "$name (port $port): reachable"
        else
            fail "$name (port $port): NOT reachable"
            SERVICES_OK=false
        fi
    done

    if [ "$SERVICES_OK" = false ]; then
        echo ""
        fail "one or more services are not running"
        info "Start services first with: ./run.sh start   (./run.sh --help lists the ways to run)"
        exit 1
    fi

    echo ""
    step "all services reachable — starting CLI..."
    echo ""
    cd "$MMR_DIR"
    exec $PY -m trader.mmr_cli
fi

# ─── Normal Mode ─────────────────────────────────────────────────────────────

hdr "MMR — Starting Services"
kv "Config:"       "$TRADER_CONFIG"
kv "Trading mode:" "$TRADING_MODE"
kv "IB host:"      "$IB_HOST"
kv "IB port:"      "$IB_PORT"
if [ "$IN_DOCKER" = true ]; then
    kv "Environment:" "Docker container"
fi
echo ""
print_api_keys "$TRADER_CONFIG"
echo ""

cd "$MMR_DIR"

# From here on this process is the launcher that runs services in this place
# (see "One Launcher Per Place"): say so before the wait for the gateway, which
# can take minutes, so that a second start typed meanwhile is refused too. The
# lock is not removed at the end: a lock whose process is gone is not believed.
# Best-effort - a run directory that cannot be written stops no start.
mkdir -p "$HOME/.local/share/mmr/run" 2>/dev/null || true
printf '%s %s\nmode=%s\nconfig=%s\n' "$$" "$LAUNCHER_PLACE" "$TRADING_MODE" "$TRADER_CONFIG" > "$LAUNCHER_LOCK" 2>/dev/null || true

# ─── Restart-All (-g) Teardown ───────────────────────────────────────────────
#
# `-g` (./run.sh restart --hybrid) is the "burn it down and start over" button. Useful when
# something is wedged: a stale Python service holding a port, a half-loaded
# IB Gateway, or you just want a clean slate. We:
#   1. SIGINT any leftover trader.{data,trader,strategy}_service processes
#      from a previous run (they may be orphaned if the parent terminal
#      was closed without Ctrl-C).
#   2. SIGKILL any survivors after a grace period.
#   3. Bring the IB Gateway container down via ./docker.sh -d (which is
#      already runtime-agnostic — works under docker or podman).
# After this, the "Start IB Gateway" block below sees no listening port
# and starts the container fresh.

if [ "$RESTART_ALL" = true ] && [ "$IN_DOCKER" != true ]; then
    hdr "Tearing down existing MMR stack (-g)"
    step "Stopping leftover MMR python services..."
    LEFTOVER_FOUND=false
    for svc in strategy_service trader_service data_service; do
        # Match `python -m trader.<svc>` or any path containing trader.<svc>.
        # Use pgrep -f to scan the whole command line; -lf prints PID+cmd.
        pids=$(pgrep -f "trader\.${svc}" 2>/dev/null || true)
        for p in $pids; do
            # Skip ourselves / our subshells (pgrep -f matches this script
            # too if we have the service name in our command line; we
            # don't, but be defensive).
            if [ "$p" = "$$" ] || [ "$p" = "$PPID" ]; then
                continue
            fi
            if kill -0 "$p" 2>/dev/null; then
                LEFTOVER_FOUND=true
                info "  SIGINT $svc (PID $p)"
                kill -INT "$p" 2>/dev/null || true
            fi
        done
    done
    if [ "$LEFTOVER_FOUND" = true ]; then
        # Grace period for clean shutdown.
        WAIT=0
        while [ $WAIT -lt 8 ]; do
            STILL_ALIVE=false
            for svc in strategy_service trader_service data_service; do
                if pgrep -f "trader\.${svc}" >/dev/null 2>&1; then
                    STILL_ALIVE=true
                fi
            done
            [ "$STILL_ALIVE" = false ] && break
            sleep 1
            WAIT=$((WAIT + 1))
        done
        # Force-kill survivors.
        for svc in strategy_service trader_service data_service; do
            for p in $(pgrep -f "trader\.${svc}" 2>/dev/null || true); do
                if kill -0 "$p" 2>/dev/null; then
                    warn "  SIGKILL $svc (PID $p)"
                    kill -9 "$p" 2>/dev/null || true
                fi
            done
        done
        ok "leftover services stopped"
    else
        ok "no leftover services to stop"
    fi

    if [ "$NO_DOCKER" = true ]; then
        info "IB Gateway / TWS is yours (--no-docker): left as it is."
    else
        step "Stopping IB Gateway container..."
        if ./docker.sh -d 2>&1 | sed 's/^/  /'; then
            ok "IB Gateway container stopped"
        else
            warn "./docker.sh -d returned non-zero (continuing anyway)"
        fi
    fi
    echo ""
fi

# ─── Start IB Gateway ───────────────────────────────────────────────────────
#
# Idempotent: if the gateway port is already open, trust the existing
# container (the phase-2 API handshake below will catch any half-loaded
# state and fail loudly). Otherwise delegate to ./docker.sh -i, which
# auto-detects docker vs podman and force-recreates the container with
# the latest image + .env values.

if [ "$IN_DOCKER" = true ]; then
    info "Running inside Docker — IB Gateway is a sibling container, skipping local start."
elif [ "$NO_DOCKER" = true ]; then
    # The gateway is the user's own. Listening: use it. Not listening: stop
    # HERE, before any service is started - a service with no gateway only
    # retries - and say what to do. No container is started in its place.
    if check_tcp_port "$IB_HOST" "$IB_PORT"; then
        ok "IB Gateway / TWS is listening on $IB_HOST:$IB_PORT — using it (--no-docker: no container is started)"
    else
        fail "Nothing is listening on $IB_HOST:$IB_PORT, where the $TRADING_MODE gateway is expected. Nothing was started."
        info "  --no-docker uses an IB Gateway or TWS that you run yourself. Either:"
        info "    1. Start TWS or IB Gateway, log in to the $TRADING_MODE account, and enable its API:"
        info "       Configure > Settings > API > Settings > 'Enable ActiveX and Socket Clients'."
        info "       The socket port there is 7497 (paper) or 7496 (live) in TWS, and 4002 (paper) or"
        info "       4001 (live) in a standalone IB Gateway."
        info "    2. Tell MMR that host and port if they are not $IB_HOST:$IB_PORT: ib_server_address and"
        info "       ib_${TRADING_MODE}_port in $TRADER_CONFIG (the setup wizard asks for them:"
        info "       ./run.sh setup)."
        info "    3. Then run this again."
        info "  Or let MMR run the gateway in a container instead: ./run.sh --hybrid"
        exit 1
    fi
elif check_tcp_port "$IB_HOST" "$IB_PORT"; then
    ok "IB Gateway already listening on $IB_HOST:$IB_PORT — reusing existing container"
    info "  (use './run.sh restart --hybrid' to force a fresh restart of everything)"
else
    # Not beside a RUNNING MMR container (BUG-199). `./docker.sh -i` stops and
    # removes every container named mmr-mmr / mmr_mmr before it recreates the
    # gateway. On the machine where the Docker stack is trading, a host start
    # typed while the gateway's port is closed (its container down, or being
    # restarted by its watchdog) took the trading services down with it — no
    # strategy exit, time exit or stop repair until the stack was started
    # again — and on live left a new gateway waiting for a phone approval.
    #
    # So ask first, read-only, the question `./docker.sh -r` asks: is an MMR
    # container running? `ps` without -a lists running containers only: a
    # STOPPED left-over one is exactly what -i is there to remove, and does
    # not stop this start. No runtime, or a listing that fails: as before.
    # Not under -g: that is the operator asking for the teardown, and it has
    # already run `./docker.sh -d` above.
    MMR_CONTAINER_RUNNING=""
    if [ -n "$RUNTIME" ] && [ "$RESTART_ALL" != true ]; then
        MMR_CONTAINER_RUNNING=$($RUNTIME ps --filter "name=mmr[-_]mmr" --format '{{.Names}}' 2>/dev/null || true)
        MMR_CONTAINER_RUNNING="${MMR_CONTAINER_RUNNING//$'\n'/ }"      # one line, were there two
    fi
    if [ -n "$MMR_CONTAINER_RUNNING" ]; then
        fail "IB Gateway is not answering on $IB_HOST:$IB_PORT, and the Docker stack's MMR container is running: $MMR_CONTAINER_RUNNING"
        info "  Starting the gateway from here runs './docker.sh -i', which removes that container"
        info "  (the trading services in it) and recreates the gateway. Not done: nothing was"
        info "  started and no container was touched."
        info "    To work on the Docker stack:      ./docker.sh -u   (bring the whole stack up)"
        info "                                      ./docker.sh -r   (restart the gateway; the MMR container comes back with it)"
        info "    To run the services on this host: ./docker.sh -d   first (it stops the Docker stack), then this command again"
        exit 1
    fi
    step "Starting IB Gateway container..."
    ./docker.sh -i
fi

# ─── Wait for IB Gateway Readiness ──────────────────────────────────────────

# Phase 1: TCP port check
echo ""
step "Waiting for IB Gateway TCP port (${C_BOLD}${IB_HOST}:${IB_PORT}${C_RESET})..."
ELAPSED=0
TIMEOUT=120
while [ $ELAPSED -lt $TIMEOUT ]; do
    if check_tcp_port "$IB_HOST" "$IB_PORT"; then
        ok "$IB_HOST:$IB_PORT is accepting connections (${ELAPSED}s)"
        break
    fi
    sleep 2
    ELAPSED=$((ELAPSED + 2))
    if [ $((ELAPSED % 10)) -eq 0 ]; then
        info "  still waiting... (${ELAPSED}s)"
    fi
done

if [ $ELAPSED -ge $TIMEOUT ]; then
    fail "IB Gateway did not open port $IB_HOST:$IB_PORT within ${TIMEOUT}s"
    if [ -n "$COMPOSE" ]; then
        info "Check IB Gateway logs: $COMPOSE -f $MMR_DIR/docker-compose.yml logs ib-gateway"
    else
        info "Check IB Gateway logs: docker compose logs ib-gateway  (or podman compose ...)"
    fi
    exit 1
fi

# Phase 2: IB API handshake check (connect + managedAccounts).
#
# IBC takes a few seconds after the TCP port opens to accept the paper-
# trading disclaimer and finish the API auth handshake, so the first try
# often fails with error 10141 or "clientId X already in use" from a
# lingering previous connection. We give IB a warm-up window, rotate the
# clientId on every attempt, and only surface errors if we ultimately
# time out — otherwise the expected transient failure looks alarming.
#
# DNS workaround for podman rootless + aardvark-dns:
# Python's asyncio getaddrinfo can intermittently return EAI_NONAME for a
# sibling container's compose service name even when `nc` and `getent
# hosts` both resolve it fine (observed surfacing as
# `gaierror(-2, 'Name or service not known')`). We pre-resolve via
# `getent hosts` (libc NSS, same path nc uses) and feed the literal IP
# to ib_async so the asyncio resolver is never invoked.
IB_HOST_FOR_PY="$IB_HOST"
if [ "$IN_DOCKER" = true ] && [[ ! "$IB_HOST" =~ ^[0-9.]+$ ]] && [[ ! "$IB_HOST" =~ : ]]; then
    RESOLVED_IP=$(getent hosts "$IB_HOST" 2>/dev/null | awk '{print $1}' | head -n1)
    if [ -n "$RESOLVED_IP" ]; then
        IB_HOST_FOR_PY="$RESOLVED_IP"
        info "  resolved $IB_HOST -> $RESOLVED_IP (sidestepping asyncio DNS issue)"
    fi
fi

echo ""
step "Verifying IB Gateway API connectivity..."
info "  giving IB ${C_BOLD}8s${C_RESET}${C_DIM} to finish authentication / disclaimer handling..."
# Real seconds. The limit said 180 and added 5 per attempt, whatever an attempt
# took: 35 attempts of up to 8 s (the connect), a second (the interpreter) and
# the 5 s pause, after the first 8 s - about 500 s for a gateway that is slow to
# log in. 510 leaves it no less than that; what is new is that it is true.
WAIT_STARTED=$SECONDS
sleep 8

TIMEOUT=510
LAST_ERROR=""
ATTEMPTS=0
API_CONNECTED=false
while [ $((SECONDS - WAIT_STARTED)) -lt $TIMEOUT ]; do
    # Random clientId per attempt so a lingering prior connection doesn't
    # bounce us with "clientId X already in use".
    CID=$(( (RANDOM % 40000) + 2000 ))
    HC_OUTPUT=$($PY -c "
from ib_async import IB
ib = IB()
try:
    ib.connect('$IB_HOST_FOR_PY', $IB_PORT, clientId=$CID, timeout=8, readonly=True)
    if ib.isConnected():
        print('CONNECTED')
    else:
        print('NOT_CONNECTED')
    ib.disconnect()
except Exception as e:
    print(f'FAILED: {e}')
" 2>&1) || true
    # The whole line: NOT_CONNECTED holds the word too, and was taken for it.
    if echo "$HC_OUTPUT" | grep -qx "CONNECTED"; then
        ok "IB Gateway API connection verified ($((SECONDS - WAIT_STARTED))s)"
        API_CONNECTED=true
        break
    fi
    LAST_ERROR="$HC_OUTPUT"
    sleep 5
    ATTEMPTS=$((ATTEMPTS + 1))
    if [ $((ATTEMPTS % 3)) -eq 0 ]; then
        info "  still waiting... ($((SECONDS - WAIT_STARTED))s)"
    fi
done

if [ "$API_CONNECTED" != true ]; then
    fail "IB Gateway API not reachable after ${TIMEOUT}s"
    info "Port is open but IB may not be fully authenticated."
    info "Last output: $LAST_ERROR"
    exit 1
fi

# ─── Phase 3: IB Data-Farm Health ───────────────────────────────────────────
#
# The API handshake passing tells us nothing about whether IB Gateway can
# actually return market data. The data subsystem is a separate session
# (the "data farms") that connects post-login and can be in any of:
#   * OK        — usfarm, ushmds, secdefil reported 2104/2106/2158
#   * BROKEN    — 2103/2105 ("Market data farm connection is broken:..."),
#                 usually downstream of a session conflict (error 162)
#   * LAZY-OK   — 2107/2108 ("inactive but available upon demand"), normal
#                 idle state for farms not currently in use
#   * CONNECTING — 2119, transient; should resolve to OK within ~30 s
#
# Without this probe, a broken farm state surfaces only as opaque snapshot
# timeouts 30 minutes later — exactly the failure mode that bit us at
# 17:14 today (usfarm broken, ushmds broken, snapshot('AAPL') timed out).
#
# We don't fail startup on a degraded farm — false-positive risk is too
# high (LAZY state can look like absence-of-OK in a short window) and
# the operator may want to start services anyway and watch logs. We just
# warn loudly so the failure mode is named and pinned to the right cause.

step "Probing IB data-farm health..."
FARM_OUTPUT=$($PY -m trader.tools.ib_health \
    --host "$IB_HOST_FOR_PY" --port "$IB_PORT" --timeout 10 2>&1) || FARM_RC=$?
FARM_RC=${FARM_RC:-0}
echo "$FARM_OUTPUT" | sed "s/^/  /"
if [ "$FARM_RC" -eq 0 ]; then
    ok "data farms healthy"
elif [ "$FARM_RC" -eq 1 ]; then
    warn "data farms DEGRADED — services will start but snapshots / history may fail"
    info "  See diagnosis above. Most common fix: log out of IBKR Mobile / TWS"
    if [ "$NO_DOCKER" = true ]; then
        info "  on other devices, then restart your IB Gateway / TWS."
    else
        info "  on other devices, then './docker.sh -r' to restart the Gateway."
    fi
else
    warn "data-farm probe could not connect (rc=$FARM_RC) — continuing anyway"
fi
echo ""

# ─── Launch Services ─────────────────────────────────────────────────────────

# Ensure data and log directories exist
mkdir -p ~/.local/share/mmr/data ~/.local/share/mmr/logs

echo ""
step "Launching services..."
echo ""

# All long-lived services run under supervise() (see Supervision section):
# crash -> bounded-backoff restart; crash-loop -> circuit breaker exits the
# stack with code 42 so the container restart policy recreates it clean.
SUPERVISED_MODE=true
mkdir -p "$RUN_DIR"
rm -f "$SHUTDOWN_FLAG" "$RUN_DIR"/*.pid "$RUN_DIR"/*.breaker 2>/dev/null || true

# data_service
step "Starting data_service (supervised)..."
supervise data_service $PY -m trader.data_service &
DATA_SUP_PID=$!

sleep 3

# trader_service
step "Starting trader_service (supervised)..."
supervise trader_service $PY -m trader.trader_service &
TRADER_SUP_PID=$!

sleep 5

# strategy_service
step "Starting strategy_service (supervised)..."
supervise strategy_service $PY -m trader.strategy_service &
STRATEGY_SUP_PID=$!

sleep 3

# web_dashboard — read-only view (currencies, positions, strategies, proposals)
# on port 7424. PYTHONPATH so `web` resolves whether or not it's pip-installed.
#
# Bind address. The dashboard has no authentication unless MMR_WEB_TOKEN is
# set, and it shows the account, the positions and an approve button. In the
# container it must listen on every interface to be reachable through the
# port mapping, which docker-compose.yml pins to the host's loopback
# (127.0.0.1:7424). On the host (hybrid mode) the same 0.0.0.0 put it on the
# LAN, so there it binds loopback. WEB_HOST overrides either default.
if [ "$IN_DOCKER" = true ]; then
    WEB_BIND_HOST="${WEB_HOST:-0.0.0.0}"
else
    WEB_BIND_HOST="${WEB_HOST:-127.0.0.1}"
fi
step "Starting web_dashboard (supervised)..."
supervise web_dashboard env \
    PYTHONPATH="$MMR_DIR${PYTHONPATH:+:$PYTHONPATH}" \
    WEB_PORT="${WEB_PORT:-7424}" \
    WEB_HOST="$WEB_BIND_HOST" \
    $PY -m web.app &
WEB_SUP_PID=$!

# trigger_service — tells an LLM (or a person) that waits in `mmr triggers wait`
# when a price, a signal, an order or a holding does what it asked for. It places
# no order, and the trading services do not know it is there.
step "Starting trigger_service (supervised)..."
supervise trigger_service $PY -m trader.trigger_service &
TRIGGER_SUP_PID=$!

# Optional container-local JSON reports. Losing this helper returns clients
# to the ordinary CLI, and must never restart the trading services.
if [ "$IN_DOCKER" = true ] && $PY -c 'import os, sys; from trader.cli_reports import default_install; sys.exit(not default_install(os.environ))'; then
    supervise report_worker $PY -m trader.report_worker &
    REPORT_SUP_PID=$!
fi

# pycron (cron-only) — the services above are launched directly, so load ONLY
# the scheduled jobs from pycron.yaml. Without this nothing ever fires them.
# A job is scheduled only if it is NAMED here: one defined in pycron.yaml and
# missing from this list never runs, and nothing says so. sleeve_upkeep was
# exactly that from the day it was added until 2026-11-16 (it had only ever
# been run by hand). tests/test_ops_scripts.py holds this list to the
# template's scheduled jobs. Its web port (7425) doubles as a double-start
# guard: a second instance fails the bind and exits before scheduling anything.
#
# `exec`: supervise() writes down the PID of what it started. Without it that is
# the subshell this function runs in, and a stop signalled the shell, not pycron.
run_pycron() {
    # A redirect has no rotation of its own: one old log is kept, moved aside
    # when pycron starts, which is the one moment nothing has the file open.
    local log="$HOME/.local/share/mmr/logs/pycron_cron.log" size
    size=$({ wc -c < "$log"; } 2>/dev/null || echo 0)
    [ "$size" -le "$PYCRON_LOG_MAX_BYTES" ] || mv -f "$log" "$log.1" || true
    exec $PY -m pycron.pycron --config "$HOME/.config/mmr/pycron.yaml" \
        -s db_backup -s data_refresh_us -s data_refresh_asx -s data_refresh_holdings -s data_audit \
        -s sleeve_upkeep -s preflight_us -s preflight_asx \
        --no-health-check \
        >> "$log" 2>&1
}
PYCRON_LOG_MAX_BYTES=20000000
PYCRON_SUP_PID=""
if [ "$IN_DOCKER" = true ]; then
    step "Starting pycron (cron jobs: db_backup, data_refresh_*, data_audit, sleeve_upkeep, preflight_*; supervised)..."
    supervise pycron run_pycron &
    PYCRON_SUP_PID=$!
fi

echo ""
hdr "All services running (supervised)"
kv "data_service"     "PID $(_svc_pid data_service)"
kv "trader_service"   "PID $(_svc_pid trader_service)"
kv "strategy_service" "PID $(_svc_pid strategy_service)"
kv "web_dashboard"    "PID $(_svc_pid web_dashboard) (http://localhost:${WEB_PORT:-7424})"
kv "trigger_service"  "PID $(_svc_pid trigger_service)"
if [ -n "$PYCRON_SUP_PID" ]; then
    kv "pycron (cron)" "PID $(_svc_pid pycron)"
fi
kv "supervision"      "crash -> restart w/ backoff; crash-loop -> exit 42 (container recreate)"
kv ""                 "(web_dashboard / pycron crash-loop: that one service stays down)"
echo ""
info "Press Ctrl-C to stop all services"
info "Run './run.sh cli' in another terminal for the CLI"
info "After startup, assert trade-readiness with: mmr verify"
if [ "$NO_DOCKER" != true ]; then
    info "IB Gateway VNC: vnc://localhost:5901"
fi
echo ""

# ─── Wait for Supervisors ────────────────────────────────────────────────────

# Supervisors never exit on their own except (a) deliberate shutdown (flag)
# or (b) circuit breaker. Detect (b) and, for a trading service, bring the
# whole stack down with the breaker's exit code so `restart: unless-stopped`
# recreates a clean container.
while true; do
    for pid_info in "$DATA_SUP_PID:data_service" "$TRADER_SUP_PID:trader_service" "$STRATEGY_SUP_PID:strategy_service" "$WEB_SUP_PID:web_dashboard" "$PYCRON_SUP_PID:pycron" "$REPORT_SUP_PID:report_worker" "$TRIGGER_SUP_PID:trigger_service"; do
        pid="${pid_info%%:*}"
        name="${pid_info##*:}"
        if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
            # A side service that cannot hold itself up
            # is left DOWN and the trading services stay up. Tearing the stack
            # down for it meant a typo in ~/.config/mmr/pycron.yaml restarted
            # trader_service and strategy_service every ~75 s, for ever. The
            # breaker file stays in place (scripts/monitor_health.sh reports
            # it) until the next start clears it.
            if [ -f "$RUN_DIR/$name.breaker" ] && { [ "$name" = "pycron" ] || [ "$name" = "web_dashboard" ] || [ "$name" = "report_worker" ] || [ "$name" = "trigger_service" ]; }; then
                echo ""
                fail "$name hit the restart circuit-breaker ($(cat "$RUN_DIR/$name.breaker")) — NOT restarting it again"
                fail "$name is DOWN and stays down until the stack is restarted; the trading services are left running"
                if [ "$name" = "pycron" ]; then
                    fail "no scheduled job will run (db_backup, data_refresh_*, data_audit, preflight_*): fix ~/.config/mmr/pycron.yaml (see logs/pycron_cron.log), then restart the stack"
                    # Say so in pycron's own log too: that is where its last
                    # traceback is, and where the next reader will look.
                    echo "$(date '+%Y-%m-%d %H:%M:%S') start_services.sh: pycron stopped by the restart circuit-breaker ($(cat "$RUN_DIR/$name.breaker")); no scheduled job will run until the stack is restarted" \
                        >> "$HOME/.local/share/mmr/logs/pycron_cron.log" 2>/dev/null || true
                    PYCRON_SUP_PID=""
                elif [ "$name" = "report_worker" ]; then
                    REPORT_SUP_PID=""
                elif [ "$name" = "trigger_service" ]; then
                    fail "nothing that \`mmr triggers\` watches will be told until then (\`mmr logs\` says why)"
                    TRIGGER_SUP_PID=""
                else
                    WEB_SUP_PID=""
                fi
                continue
            fi
            if [ -f "$RUN_DIR/$name.breaker" ]; then
                echo ""
                fail "$name hit the restart circuit-breaker ($(cat "$RUN_DIR/$name.breaker"))"
                fail "tearing the stack down with exit 42 — restart policy will recreate it clean"
                CLEANUP_EXIT_CODE=42
                cleanup
            fi
            # Supervisor gone without a breaker file: killed externally or a
            # shutdown already in flight. Report once and stop tracking it.
            echo ""
            fail "$name supervisor (PID $pid) is gone (no circuit-breaker file)"
            case "$name" in
                data_service)     DATA_SUP_PID="" ;;
                trader_service)   TRADER_SUP_PID="" ;;
                strategy_service) STRATEGY_SUP_PID="" ;;
                web_dashboard)    WEB_SUP_PID="" ;;
                report_worker)    REPORT_SUP_PID="" ;;
                trigger_service)  TRIGGER_SUP_PID="" ;;
                pycron)           PYCRON_SUP_PID="" ;;
            esac
            if [ -z "$DATA_SUP_PID" ] && [ -z "$TRADER_SUP_PID" ] && [ -z "$STRATEGY_SUP_PID" ]; then
                fail "all service supervisors have exited"
                exit 1
            fi
        fi
    done
    sleep 2
done
