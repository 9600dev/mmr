#!/bin/bash

set -o errexit -o pipefail -o noclobber -o nounset

# usually /home/trader/mmr
BUILDDIR=$(cd $(dirname "$0"); pwd)

# Sibling news scraper repo. Default to ~/dev/scraper so the standard checkout
# layout works out of the box; override with NEWS_DIR=/path/to/scraper.
NEWS_DIR="${NEWS_DIR:-$HOME/dev/scraper}"

# Detect container runtime.
# 1. Use whichever is already running.
# 2. If neither is running, try to start whichever is installed.
_setup_podman_compose() {
    if podman compose version &> /dev/null; then
        COMPOSE="podman compose"
    elif command -v podman-compose &> /dev/null; then
        COMPOSE="podman-compose"
    else
        echo "Error: podman found but no compose support."
        echo "Install it with: pip3 install podman-compose"
        exit 1
    fi
}

_try_start_runtime() {
    # Try Docker
    if command -v docker &> /dev/null; then
        echo "Docker found but not running. Attempting to start..."
        if [[ "$(uname)" == "Darwin" ]]; then
            open -a Docker 2>/dev/null || true
        elif command -v systemctl &> /dev/null; then
            sudo systemctl start docker 2>/dev/null || true
        fi
        for i in $(seq 1 30); do
            if docker info &> /dev/null; then
                echo "Docker started successfully."
                RUNTIME=docker; COMPOSE="docker compose"; return 0
            fi
            sleep 1
        done
    fi
    # Try Podman
    if command -v podman &> /dev/null; then
        echo "Podman found but not running. Attempting to start machine..."
        podman machine start 2>/dev/null || { podman machine init 2>/dev/null && podman machine start 2>/dev/null; } || true
        if podman info &> /dev/null; then
            echo "Podman machine started successfully."
            RUNTIME=podman; _setup_podman_compose; return 0
        fi
    fi
    return 1
}

# Optional explicit runtime pin. Set MMR_CONTAINER_RUNTIME=docker or
# MMR_CONTAINER_RUNTIME=podman to bypass auto-detection. Useful when both
# are installed simultaneously (e.g. you just installed Docker Desktop on
# top of an existing podman setup) — without a pin, the auto-detect picks
# whichever answers `info` first, which can flip between invocations and
# leaves you with a half-podman / half-docker stack where containers from
# one runtime hold ports the other tries to bind. The same env var is
# honoured by scraper/docker.sh so the entire stack can be pinned in one
# place via your shell rc.
if [[ -n "${MMR_CONTAINER_RUNTIME:-}" ]]; then
    case "$MMR_CONTAINER_RUNTIME" in
        docker)
            if ! command -v docker &> /dev/null; then
                echo "Error: MMR_CONTAINER_RUNTIME=docker but docker is not installed."
                exit 1
            fi
            if ! docker info &> /dev/null; then
                echo "Error: MMR_CONTAINER_RUNTIME=docker but docker is not running."
                echo "  Start Docker Desktop and re-run."
                exit 1
            fi
            RUNTIME=docker
            COMPOSE="docker compose"
            ;;
        podman)
            if ! command -v podman &> /dev/null; then
                echo "Error: MMR_CONTAINER_RUNTIME=podman but podman is not installed."
                exit 1
            fi
            if ! podman info &> /dev/null; then
                echo "Error: MMR_CONTAINER_RUNTIME=podman but the podman machine is not running."
                echo "  Run: podman machine start"
                exit 1
            fi
            RUNTIME=podman
            _setup_podman_compose
            ;;
        *)
            echo "Error: MMR_CONTAINER_RUNTIME='$MMR_CONTAINER_RUNTIME' (must be 'docker' or 'podman')"
            exit 1
            ;;
    esac
    _RUNTIME_PINNED=1
# Auto-detect — prefer docker when both are running. Cross-runtime collisions
# (docker container vs podman container with the same compose name / port)
# do NOT cross-cancel: docker's port-bind will fail with "address already
# in use" and you'll see this script error out at compose-up. If that
# happens, either tear down the other runtime's containers or pin via
# MMR_CONTAINER_RUNTIME above.
elif command -v docker &> /dev/null && docker info &> /dev/null; then
    RUNTIME=docker
    COMPOSE="docker compose"
    if command -v podman &> /dev/null && podman info &> /dev/null 2>&1; then
        # Both runtimes are running. Surface this — auto-detect picked
        # docker, but the user might be sitting on podman state from a
        # previous setup. Soft warning, not an error: lots of users have
        # both installed and only ever use one at a time.
        echo "Note: both docker and podman are running; using docker."
        echo "      Set MMR_CONTAINER_RUNTIME=podman to override, or run"
        echo "      \`podman ps\` to see if you have leftover podman containers."
    fi
elif command -v podman &> /dev/null && podman info &> /dev/null; then
    RUNTIME=podman
    _setup_podman_compose
elif ! _try_start_runtime; then
    echo "Error: no working container runtime found."
    echo "  - docker: $(command -v docker &> /dev/null && echo 'installed' || echo 'not installed')"
    echo "  - podman: $(command -v podman &> /dev/null && echo 'installed' || echo 'not installed')"
    echo ""
    echo "Install Docker Desktop: https://docker.com/products/docker-desktop"
    echo "Or install podman: brew install podman"
    exit 1
fi

if [[ "${_RUNTIME_PINNED:-0}" == "1" ]]; then
    echo "Using container runtime: $RUNTIME (pinned via \$MMR_CONTAINER_RUNTIME)"
else
    echo "Using container runtime: $RUNTIME"
fi

# Where the host keeps DuckDBs, logs, TWS session state. Bind-mounted into
# the containers per docker-compose.yml — clobbering this dir wipes every
# sweep, backtest run, downloaded history bar, and IB session.
MMR_DATA_DIR="${HOME}/.local/share/mmr"

# The named volume holding the live DuckDB files (mmr.duckdb, mmr_history.duckdb).
# MUST match the `name:` under `volumes:` in docker-compose.yml, which declares it
# `external: true` so `docker compose down --volumes` can NEVER delete it — proven
# necessary: an unlabelled volume of this name IS removed by that command, which is
# what `-c` runs. Only force_clean() removes it, behind a typed confirmation.
MMR_DB_VOLUME="mmr_mmr_db_data"

_human_size() {
    # Cross-platform (macOS/Linux) human-readable size for one path.
    # macOS's `du -h` doesn't have a `-d` flag with the same semantics as GNU,
    # so we just shell out to -sh which works identically on both.
    if [ -e "$1" ]; then
        du -sh "$1" 2>/dev/null | awk '{print $1}'
    else
        echo "-"
    fi
}

print_data_sizes() {
    # Show what's on disk right up front so anyone running a destructive
    # action knows the scope of what they could lose.
    local data_db="$MMR_DATA_DIR/data/mmr.duckdb"
    local hist_db="$MMR_DATA_DIR/data/mmr_history.duckdb"
    local logs_dir="$MMR_DATA_DIR/logs"
    local tws_dir="$MMR_DATA_DIR/tws_settings"
    echo "Host data at $MMR_DATA_DIR:"
    [ -e "$data_db" ] && echo "  mmr.duckdb:          $(_human_size "$data_db")  (sweeps, backtests, proposals, universes)"
    [ -e "$hist_db" ] && echo "  mmr_history.duckdb:  $(_human_size "$hist_db")  (1-min / 1-day OHLCV)"
    [ -e "$logs_dir" ] && echo "  logs/:               $(_human_size "$logs_dir")"
    [ -e "$tws_dir" ] && echo "  tws_settings/:       $(_human_size "$tws_dir")  (IB session state)"
    if [ ! -d "$MMR_DATA_DIR" ]; then
        echo "  (no data dir yet — first run will create it)"
    fi
    echo ""
}

print_data_sizes

# Required RAM (bytes) for the full MMR stack. Set by the mem_limit values
# in docker-compose.yml (24 GB mmr + 2 GB ib-gateway = 26 GB; leave a few
# GB for the VM/kernel, so 28 GB minimum / 32 GB target).
MIN_VM_RAM_MB=28672
RECOMMENDED_VM_RAM_MB=32768

check_vm_ram() {
    # On macOS, Docker Desktop + Podman both run a Linux VM with its own
    # RAM budget — the Mac has plenty but the VM cap is what the
    # containers actually see. A 2 GB default (Podman applehv's out-of-box
    # setting) has OOM-killed trader_service + strategy_service mid-order;
    # warn loudly when we find it. On Linux, check host RAM directly.
    local ram_mb=0
    local source=""
    if [[ "$(uname)" == "Darwin" ]]; then
        if [[ "$RUNTIME" == "podman" ]]; then
            ram_mb=$(podman machine inspect 2>/dev/null \
                | awk -F'[:,]' '/"Memory"/ { gsub(/[^0-9]/,"",$2); print $2; exit }')
            source="podman machine"
        elif [[ "$RUNTIME" == "docker" ]]; then
            local mem_bytes
            mem_bytes=$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo 0)
            if [ -n "$mem_bytes" ] && [ "$mem_bytes" -gt 0 ]; then
                ram_mb=$((mem_bytes / 1024 / 1024))
            fi
            source="Docker Desktop VM"
        fi
    else
        if command -v free &> /dev/null; then
            ram_mb=$(free -m | awk '/^Mem:/ {print $2}')
            source="host"
        fi
    fi

    if [ -z "$ram_mb" ] || [ "$ram_mb" -le 0 ]; then
        echo "Warning: couldn't determine ${source:-VM} RAM — skipping sizing check."
        echo ""
        return 0
    fi

    if [ "$ram_mb" -lt "$MIN_VM_RAM_MB" ]; then
        echo "=============================================================="
        echo "  RAM WARNING: $source has ${ram_mb} MB (minimum ${MIN_VM_RAM_MB} MB)"
        echo "=============================================================="
        echo "  trader_service + strategy_service have been OOM-killed in"
        echo "  production at 2 GB. Recommended: ${RECOMMENDED_VM_RAM_MB} MB."
        if [[ "$(uname)" == "Darwin" && "$RUNTIME" == "podman" ]]; then
            echo ""
            echo "  To resize the Podman VM (requires restart):"
            echo "    podman machine stop"
            echo "    podman machine set --memory ${RECOMMENDED_VM_RAM_MB}"
            echo "    podman machine start"
        elif [[ "$(uname)" == "Darwin" && "$RUNTIME" == "docker" ]]; then
            echo ""
            echo "  Open Docker Desktop → Settings → Resources → Memory,"
            echo "  bump to ${RECOMMENDED_VM_RAM_MB} MB or more."
        fi
        echo ""
        if [ -t 0 ] && [ -t 1 ]; then
            read -p "Continue anyway? [y/N]: " answer
            case "${answer:-n}" in
                y|Y|yes) ;;
                *) echo "Aborting. Resize and re-run."; exit 1 ;;
            esac
        else
            echo "(non-interactive, continuing — rebuild is up to you)"
        fi
        echo ""
    else
        echo "$source RAM: ${ram_mb} MB (>= ${MIN_VM_RAM_MB} MB required) ✓"
        echo ""
    fi
}

check_vm_ram

# ─── Colors ──────────────────────────────────────────────────────────────────
if [ -n "${NO_COLOR:-}" ]; then
    DC_RESET="" DC_GREEN="" DC_RED="" DC_DIM=""
elif [ -t 1 ] || [ "${FORCE_COLOR:-0}" = "1" ]; then
    DC_RESET=$'\033[0m' DC_GREEN=$'\033[32m' DC_RED=$'\033[31m' DC_DIM=$'\033[2m'
else
    DC_RESET="" DC_GREEN="" DC_RED="" DC_DIM=""
fi

_api_key_status_d() {
    local label="$1" yaml_key="$2" env_var="$3" yaml_file="$4"
    local env_val="${!env_var:-}"
    local yaml_val=""
    if [ -f "$yaml_file" ]; then
        yaml_val=$(
            grep -E "^[[:space:]]*${yaml_key}[[:space:]]*:" "$yaml_file" 2>/dev/null \
                | head -n1 \
                | sed -E "s/^[[:space:]]*${yaml_key}[[:space:]]*:[[:space:]]*//" \
                | sed -E 's/^"//;  s/"$//'                                          \
                | sed -E "s/^'//;  s/'$//"                                          \
                | sed -E 's/[[:space:]]+$//'
        )
    fi
    if [ -n "$env_val" ]; then
        printf "  %-18s${DC_GREEN}✓ set via \$%s (...%s)${DC_RESET}\n" "$label" "$env_var" "${env_val: -4}"
    elif [ -n "$yaml_val" ]; then
        if [ ${#yaml_val} -gt 4 ]; then
            printf "  %-18s${DC_GREEN}✓ set (...%s)${DC_RESET}\n" "$label" "${yaml_val: -4}"
        else
            printf "  %-18s${DC_GREEN}✓ set${DC_RESET}\n" "$label"
        fi
    else
        printf "  %-18s${DC_RED}✗ not set (export \$%s or set %s in trader.yaml)${DC_RESET}\n" \
            "$label" "$env_var" "$yaml_key"
    fi
}

# Show whether data-feed API keys are configured. Reads from
# $HOME/.config/mmr/secrets.env (if present, sourced for KEY=VALUE
# lines), then env vars, then $HOME/.config/mmr/trader.yaml — first
# non-empty wins. Same priority order as scripts/start_services.sh.
print_api_keys() {
    local secrets_file="$HOME/.config/mmr/secrets.env"
    if [ -f "$secrets_file" ]; then
        set -a
        # shellcheck disable=SC1090
        source "$secrets_file"
        set +a
    fi
    local yaml_file="${HOME}/.config/mmr/trader.yaml"
    echo "${DC_DIM}Data feed API keys${DC_RESET}"
    _api_key_status_d "Massive/Polygon" "massive_api_key"    "MASSIVE_API_KEY"    "$yaml_file"
    _api_key_status_d "TwelveData"      "twelvedata_api_key" "TWELVEDATA_API_KEY" "$yaml_file"
    echo ""
}

print_vnc_url() {
    # Print a clickable vnc:// URL for the IB Gateway desktop.
    # macOS Terminal and iTerm2 auto-link the vnc:// scheme (⌘-click opens
    # Screen Sharing). Password is not embedded in the URL — it would land
    # in scrollback/logs.
    local prefix="${1:-}"
    # Compose defaults VNC_SERVER_PASSWORD to "trader" when unset.
    local vnc_pass="trader"
    if [ -f "$BUILDDIR/.env" ]; then
        local from_env
        from_env=$(grep -E '^VNC_SERVER_PASSWORD=' "$BUILDDIR/.env" 2>/dev/null | cut -d= -f2- || echo "")
        if [ -n "$from_env" ]; then
            vnc_pass="$from_env"
        fi
    fi
    echo "${prefix}IB Gateway VNC: vnc://localhost:5901"
    if [ "$vnc_pass" = "trader" ]; then
        echo "${prefix}  (password: trader)"
    else
        echo "${prefix}  (password: see VNC_SERVER_PASSWORD in .env)"
    fi
}

echo_usage() {
    echo "usage: docker.sh -- helper script to manage MMR + IB Gateway containers"
    echo
    echo "  Uses docker-compose with IB Gateway sidecar container."
    echo "  Supports both docker and podman (auto-detected)."
    echo "  ./run.sh is the front door for starting, stopping and inspecting MMR"
    echo "  (./run.sh --help); it calls this script for everything in a container."
    echo
    echo "  -b, -g, -s and -a refuse code that has not passed a whole run of the test"
    echo "  suite (scripts/suite_gate.py run; MMR_DEPLOY_UNTESTED=1 overrides)."
    echo
    echo "  -b (build MMR image)"
    echo "  -u (up: start all containers — IB Gateway + MMR. A stack that is"
    echo "      already running is left untouched; use -g to rebuild + recreate)"
    echo "  -i (ib-only: start only IB Gateway for local development)"
    echo "  -d (down: stop and remove all containers)"
    echo "  -c (clean: remove all images and containers — the DuckDB volume"
    echo "      SURVIVES; it is declared external in docker-compose.yml)"
    echo "  -f (force clean: images + containers + build cache + HOST DATA"
    echo "      + the DuckDB volume"
    echo "      — prompts for confirmation before wiping sweeps/backtests/history;"
    echo "      set MMR_FORCE_CLEAN_KEEP_DATA=1 to skip the data wipe)"
    echo "  -s (sync code to running MMR container)"
    echo "  -a (sync all files to running MMR container, untracked ones included —"
    echo "      except .env*, secrets, docs/OPERATIONAL_STATE.md, .git, .venv, caches)"
    echo "  -g (go: build, start all containers, wait for healthy, then run"
    echo "      'mmr verify' from the HOST and print the result. Exits non-zero"
    echo "      on FAIL. Does NOT shell in — use -e, or MMR_GO_SHELL=1 to land"
    echo "      in a container shell as it used to.)"
    echo "  --start (start: what ./run.sh runs. A stack that is already running is"
    echo "      left EXACTLY as it is - no build, no pull, no compose; otherwise as -u."
    echo "      Then, like -g: wait for healthy, run 'mmr verify' from the HOST, print"
    echo "      the result and exit non-zero on FAIL. Never rebuilds: -g does.)"
    echo "  -l (logs: tail logs from all containers)"
    echo "  -r (restart-ib: restart the IB Gateway container; the MMR container"
    echo "      depends on it, so it is stopped (SIGTERM, 30s) and recreated too"
    echo "      if it was running)"
    echo "  -e (exec: shell into running MMR container)"
    echo "  -n (news: bring up the news scraper stack at \$NEWS_DIR"
    echo "      — default ~/dev/scraper; idempotent. Used by the news skill.)"
    echo "  -B [name] (backup DuckDB files from the named volume to"
    echo "      ~/.local/share/mmr/backups/<name>/ — defaults to a timestamp"
    echo "      if no name given. Briefly stops the MMR container so the"
    echo "      copy is consistent, then restarts.)"
    echo ""
}

b=n c=n f=n u=n d=n s=n a=n g=n l=n e=n i=n r=n n=n B=n S=n
BACKUP_NAME=""

while [[ $# -gt 0 ]]; do
  case $1 in
    -b|--build)
      b=y
      shift
      ;;
    -u|--up)
      u=y
      shift
      ;;
    -d|--down)
      d=y
      shift
      ;;
    -c|--clean)
      c=y
      shift
      ;;
    -f|--force)
      f=y
      shift
      ;;
    -g|--go)
      g=y
      shift
      ;;
    --start)
      S=y
      shift
      ;;
    -s|--sync)
      s=y
      shift
      ;;
    -a|--sync_all)
      a=y
      shift
      ;;
    -l|--logs)
      l=y
      shift
      ;;
    -e|--exec)
      e=y
      shift
      ;;
    -i|--ib-only)
      i=y
      shift
      ;;
    -r|--restart-ib)
      r=y
      shift
      ;;
    -n|--news)
      n=y
      shift
      ;;
    -B|--backup)
      B=y
      shift
      # Optional positional arg: backup name (must not look like a flag).
      if [[ $# -gt 0 && ! "$1" =~ ^- ]]; then
        BACKUP_NAME="$1"
        shift
      fi
      ;;
    -*|--*)
      echo "Unknown option $1"
      echo_usage
      exit 1
      ;;
    *)
      shift
      ;;
  esac
done

# show usage if no action flags were set
if [[ $b == "n" && $c == "n" && $f == "n" && $u == "n" && $d == "n" && $s == "n" && $a == "n" && $g == "n" && $l == "n" && $e == "n" && $i == "n" && $r == "n" && $n == "n" && $B == "n" && $S == "n" ]]; then
    echo_usage
    exit 0
fi

# What is wrong with this trading mode and account number together; nothing
# when they fit. It is trader_service's own rule (Trader._assert_account_pinned:
# a paper account's number starts with "D", a live one's does not), asked here
# because there it is found only after the image is built and the gateway has
# logged in, and it stops the whole stack. An EMPTY number is no finding:
# trader.yaml may state it.
account_mode_problem() {        # account_mode_problem <mode> <account>
    case "$1" in
        paper)
            case "$2" in
                D*|"") ;;
                *) echo "the trading mode is paper, but the account number is a live account's (a paper number starts with D: DU...)" ;;
            esac
            ;;
        live)
            case "$2" in
                D*) echo "the trading mode is live, but the account number is a paper account's (it starts with D)" ;;
            esac
            ;;
        *) echo "TRADING_MODE has to be paper or live" ;;
    esac
}

# Account numbers are cut to their letters in everything this script prints:
# its output gets pasted into issues and chats.
mask_accounts() {
    LC_ALL=C sed -E 's/([A-Z]{1,3})[0-9]{4,}/\1.../g'
}

# Asked before anything is built, stopped or started: an .env that names a pair
# trader_service will refuse costs nothing here, and a running stack otherwise.
check_account() {
    local values mode account problem
    if [ ! -f "$BUILDDIR/.env" ]; then
        return 0                # the first start asks for it, and checks the answer
    fi
    values="$(set +o nounset; source "$BUILDDIR/.env" > /dev/null 2>&1; printf '%s|%s' "${TRADING_MODE:-paper}" "${IB_ACCOUNT:-}")"
    # The mode as the container's entrypoint reads it: any case, no blanks.
    mode="$(printf '%s' "${values%%|*}" | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]')"
    account="${values#*|}"
    problem="$(account_mode_problem "$mode" "$account")"
    if [ -z "$problem" ]; then
        return 0
    fi
    {
        echo ""
        echo "MMR cannot start with this .env: $problem."
        echo "  $BUILDDIR/.env says TRADING_MODE=$mode and IB_ACCOUNT=$(printf '%s' "$account" | mask_accounts)"
        echo ""
        echo "  To trade on paper: TRADING_MODE=paper, and IB_ACCOUNT=<your paper account number, DU...>"
        echo "  To trade live:     TRADING_MODE=live, IB_ACCOUNT=<your live account number>, and that account's login"
        echo ""
        echo "trader_service refuses to run on such a pair, so that no order reaches the wrong account."
        echo "Nothing was built, started or stopped. Correct .env and run the same command again."
    } >&2
    exit 1
}

# Prompt for IB credentials and write .env file
setup_credentials() {
    echo ""
    echo "============================================================"
    echo "  MMR First-Time Setup"
    echo "============================================================"
    echo ""

    local userid password account trading_mode vnc_password timezone mode_choice problem

    # The mode comes first: it decides which account number is the right one.
    echo "Trading mode:"
    echo "  1) paper - simulated money (default)"
    echo "  2) live  - real money"
    read -p "Select [1]: " mode_choice
    case "${mode_choice:-1}" in
        2|live) trading_mode="live" ;;
        *) trading_mode="paper" ;;
    esac

    echo ""
    read -p "Interactive Brokers username: " userid
    read -s -p "Interactive Brokers password: " password
    echo ""

    echo ""
    if [ "$trading_mode" = "paper" ]; then
        echo "Your PAPER account number starts with DU. It is not your live number (U...):"
        echo "IBKR shows it when you are logged in to paper trading."
    else
        echo "Your LIVE account number starts with U."
    fi
    while :; do
        # `|| exit`: at the end of the input this would otherwise ask for ever.
        read -p "IB $trading_mode account number: " account || exit 1
        account="$(printf '%s' "$account" | tr '[:lower:]' '[:upper:]' | tr -d '[:space:]')"
        if [ -z "$account" ]; then
            echo "  An account number is needed: MMR does not start without one."
            continue
        fi
        problem="$(account_mode_problem "$trading_mode" "$account")"
        if [ -z "$problem" ]; then
            break
        fi
        echo "  Not saved: $problem."
        echo "  Type the $trading_mode account's number, or press Ctrl-C and start again to choose the other mode."
    done
    echo ""

    read -p "Timezone [America/New_York]: " timezone
    timezone="${timezone:-America/New_York}"

    read -p "VNC password for IB Gateway GUI [trader]: " vnc_password
    vnc_password="${vnc_password:-trader}"

    # check_env() calls this when .env EXISTS but has empty credentials, and this
    # script runs under `set -o noclobber` — so a plain `>` here aborts the whole
    # script (errexit) immediately after the user has typed their IB password.
    # Back the old file up first: it is hand-editable by design (see the header
    # below), so regenerating would otherwise silently discard those edits.
    if [ -f "$BUILDDIR/.env" ]; then
        local backup
        backup="$BUILDDIR/.env.bak_$(date +%Y-%m-%d_%H-%M-%S)"
        cp "$BUILDDIR/.env" "$backup"
        chmod 600 "$backup" 2>/dev/null || true
        echo ""
        echo "Existing .env backed up to $(basename "$backup")"
        echo "  Regenerating replaces hand-edited settings — merge anything custom back."
    fi
    # Create empty and lock down BEFORE the password is written, so it never
    # exists on disk world-readable. `:>|` overrides noclobber; the heredoc then
    # appends (>> is unaffected by noclobber).
    : >| "$BUILDDIR/.env"
    chmod 600 "$BUILDDIR/.env"
    cat >> "$BUILDDIR/.env" <<EOF
# MMR Configuration — generated by docker.sh
# Edit this file to change credentials or settings.
# Mode 600 deliberately — this file holds the IB password in plaintext.

# IB Gateway credentials
TWS_USERID=${userid}
TWS_PASSWORD=${password}

# Trading mode: paper or live
TRADING_MODE=${trading_mode}

# IB account number. It has to be an account of the mode above: DU... for paper,
# U... for live. MMR does not start on any other pair.
IB_ACCOUNT=${account}

# Timezone
TIME_ZONE=${timezone}

# VNC password for IB Gateway GUI (default: "trader"; bound to 127.0.0.1:5901 only)
VNC_SERVER_PASSWORD=${vnc_password}

# IB Gateway settings
TWS_ACCEPT_INCOMING=accept
READ_ONLY_API=no
TWOFA_TIMEOUT_ACTION=restart
RELOGIN_AFTER_TWOFA_TIMEOUT=yes
EXISTING_SESSION_DETECTED_ACTION=primaryoverride
AUTO_RESTART_TIME="11:59 PM"
ALLOW_BLIND_TRADING=no

# Gateway recovery (docs/MONITORING.md, "Gateway recovery"). The watchdog inside
# the gateway container restarts the gateway when trader_service states that it
# has been logged out of IBKR for ten minutes with its API port still up.
#   restart   the default. A PAPER gateway is restarted; a LIVE gateway only
#             REPORTS until the second line below arms it
#   report    evaluate everything, restart nothing, say so
#   off       do not read the statement at all
# Read when the gateway container is CREATED (./docker.sh -r), not on a restart.
#MMR_GATEWAY_UPSTREAM_RECOVERY=restart
# Exactly 1 lets a LIVE gateway restart itself. A restart there is a full login
# that waits for an IBKR Mobile approval. Ignored on a paper gateway.
#MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1
EOF

    echo ""
    echo "Credentials saved to $BUILDDIR/.env"
    echo "You can edit this file later to change settings."
    echo ""
}

# check for .env file, prompt if missing or incomplete
check_env() {
    if [ ! -f "$BUILDDIR/.env" ]; then
        setup_credentials
    fi

    # Check if credentials are filled in
    source "$BUILDDIR/.env"
    if [ -z "${TWS_USERID:-}" ] || [ -z "${TWS_PASSWORD:-}" ]; then
        echo "IB credentials are not set in .env"
        read -p "Set up credentials now? [Y/n]: " answer
        case "${answer:-y}" in
            n|N|no) echo "Skipping — IB Gateway will not be able to log in." ;;
            *)
                setup_credentials
                source "$BUILDDIR/.env"     # compose prefers what this shell exports
                ;;
        esac
    fi
}

# Code reaches the stack through three doors: an image build (-b, -g), -s and -a.
# Each asks first whether THIS code - the working tree, uncommitted edits
# included - passed a whole run of the test suite (scripts/suite_gate.py).
# 1 is "no" and refuses. Anything else that is not 0 is "cannot say" (no run
# was ever recorded in this clone, no git, no python3) and goes on, saying so.
require_a_suite_pass() {
    local rc=0
    if [ "${MMR_DEPLOY_UNTESTED:-}" = "1" ]; then
        echo "WARNING: MMR_DEPLOY_UNTESTED=1 - deploying without asking whether this code passed the test suite."
        return 0
    fi
    python3 "$BUILDDIR/scripts/suite_gate.py" check || rc=$?
    if [ "$rc" -eq 1 ]; then
        echo "Refused: nothing was built, copied or stopped. To deploy it all the same: MMR_DEPLOY_UNTESTED=1 ./docker.sh ..."
        exit 1
    fi
    if [ "$rc" -ne 0 ]; then
        echo "NOTE: the test-suite gate could not judge this code (status $rc); going on."
    fi
}

build() {
    require_a_suite_pass
    echo "Building MMR image..."
    echo ""
    $COMPOSE -f "$BUILDDIR/docker-compose.yml" build mmr
}

# How long a container gets between SIGTERM and SIGKILL when this script
# stops it. start_services.sh's cleanup needs up to ~10s to take the services down
# in order (strategy, trader, data) after SIGINT; a bare `rm -f` is SIGKILL
# with no warning at all.
STOP_GRACE_SECONDS=30

# Stop gracefully, then remove. usage: _stop_and_remove <container id>...
# `stop` on an already-stopped container returns at once; every step is
# best-effort so a container that vanished meanwhile is not an error.
_stop_and_remove() {
    local cid
    for cid in "$@"; do
        $RUNTIME stop -t "$STOP_GRACE_SECONDS" "$cid" >/dev/null 2>&1 || true
        $RUNTIME rm -f "$cid" >/dev/null 2>&1 || true
    done
}

# True when the project's two containers (ib-gateway, mmr) both exist, are
# running, and neither reports itself unhealthy. `starting` counts as fine (a
# second `-u` during the 4-5 minute start period must not tear the stack
# down), and so does a container with no healthcheck.
_stack_is_up() {
    local svc cid cids count state
    for svc in ib-gateway mmr; do
        cids="$($RUNTIME ps -a -q --filter "name=mmr[-_]${svc}" 2>/dev/null || true)"
        count=0
        for cid in $cids; do
            count=$((count + 1))
            state="$($RUNTIME inspect --format \
                '{{.State.Status}}/{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' \
                "$cid" 2>/dev/null || echo unknown)"
            case "$state" in
                running/healthy|running/starting|running/none|running/) ;;
                *) return 1 ;;
            esac
        done
        # Exactly one: none means it is not up, several means leftovers from
        # another naming scheme that the recovery path has to clear.
        if [ "$count" -ne 1 ]; then
            return 1
        fi
    done
    return 0
}

up() {
    check_env
    print_api_keys
    # Ensure bind-mount directories exist on host
    mkdir -p "$HOME/.local/share/mmr/data" "$HOME/.local/share/mmr/logs" "$HOME/.local/share/mmr/tws_settings"
    local already_up=""
    if _stack_is_up; then
        # `-u` is "start the containers", and is what the CLI tells people to
        # run. It used to `rm -f` (SIGKILL) everything on the project network
        # first, so running it against a live stack killed trader_service and
        # strategy_service mid-session with no shutdown at all. A stack that
        # is already up is left alone: no image pull (a newer gateway image
        # would make compose recreate the gateway and log the session out), no
        # removal, and the `compose up -d` below is then a no-op unless the
        # MMR image or the compose file changed (compose then recreates that
        # container itself, SIGTERM first).
        already_up=1
        echo "IB Gateway + MMR containers are already running — leaving them as they are."
        echo "  (-g rebuilds and recreates the stack; -r restarts the gateway; -d stops it.)"
        echo ""
    else
        echo "Pulling latest IB Gateway image..."
        $COMPOSE -f "$BUILDDIR/docker-compose.yml" pull ib-gateway
        echo ""
        echo "Starting IB Gateway + MMR containers..."
        echo ""
        # Recovery path: something is missing, stopped or unhealthy. Clear
        # what is there so compose starts from a clean slate — gracefully, and
        # MMR before the gateway it is connected to.
        #
        # Sweep any mmr-mmr / mmr_mmr containers, including ones that somehow
        # aren't attached to mmr_default (e.g. left over from a previous run
        # on a different network name). Without this, `./docker.sh -g` can't
        # recover from the stuck-dependent state described in
        # `_remove_mmr_dependents`.
        _remove_mmr_dependents
        # Remove stale network to avoid label mismatch errors (podman/docker-compose compat).
        # Must remove containers using the network first, then the network itself.
        _stop_and_remove $($RUNTIME ps -a -q --filter network=mmr_default 2>/dev/null)
        $RUNTIME network rm mmr_default 2>/dev/null || true
    fi
    # docker-compose.yml declares the DB volume `external: true` (so `down
    # --volumes` can't destroy it), and compose refuses to CREATE an external
    # volume — so ensure it exists first or `up` fails with "external volume not
    # found" on a fresh machine. Idempotent: a no-op when it already exists, and
    # it must run before seed_db_if_empty, whose early-return paths mean it
    # cannot be relied on to create the volume.
    $RUNTIME volume create "$MMR_DB_VOLUME" >/dev/null || {
        echo "Failed to create/verify volume $MMR_DB_VOLUME" >&2
        exit 1
    }
    # Mark the HOST data dir as shadowed. compose overlays this directory with the
    # mmr_db_data volume, so trader.yaml's single `duckdb_path` resolves to a
    # DIFFERENT file here than it does in the container — and DuckDB silently
    # CREATES the host one on open, so host-side `mmr backtests` answered
    # `{"data": []}` instead of failing. This marker is invisible inside the
    # container (the volume covers it), which is what makes it a reliable
    # discriminator; trader/data/duckdb_store.py refuses to open a DB next to it.
    mkdir -p "$MMR_DATA_DIR/data"
    # `>|` not `>`: this script runs under `set -o noclobber`, so a plain `>`
    # REFUSES to overwrite an existing file — which, combined with errexit, meant
    # the second `-g` aborted `up()` before compose ever ran and left the stack
    # down. Rewriting each time keeps the text current if this marker changes.
    cat >| "$MMR_DATA_DIR/data/.db_in_container_volume" <<'MARKER'
This directory is shadowed by the Docker named volume `mmr_db_data`.

The DuckDB files the MMR services actually read/write live INSIDE the container
at /home/trader/.local/share/mmr/data/ (the volume), NOT here. Any *.duckdb in
this host directory is an empty stub that DuckDB created on open.

trader/data/duckdb_store.py refuses to open a database next to this marker and
raises ShadowedDatabaseError, so a host-side DB command fails loudly instead of
returning empty results. Run DB-backed commands in the container:

    ./docker.sh -e      # then: mmr backtests / mmr proposals / ...

RPC-backed commands (status, portfolio, orders, verify, buy/sell, approve) work
fine from the host — the ZMQ ports are mapped to 127.0.0.1.

Set MMR_ALLOW_HOST_DB=1 to deliberately use a host-side database anyway.
Delete this file if you stop using the container (non-Docker install).
MARKER
    # Disaster-recovery: if the DB volume is empty (lost / reset / fresh machine),
    # seed it from the newest host backup BEFORE the services start. No-op when the
    # volume already has data.
    seed_db_if_empty
    $COMPOSE -f "$BUILDDIR/docker-compose.yml" up -d
    echo ""
    if [[ -n "$already_up" ]]; then
        echo "Stack was already up. Use './docker.sh -e' to exec in, or './docker.sh -l' for logs."
    else
        echo "Containers started. Use './docker.sh -e' to exec in, or './docker.sh -l' for logs."
    fi
    print_vnc_url
}

# `--start`: bring the stack up unless it is up already. `up` leaves a running
# stack's containers alone too, but still runs `compose up -d` - which
# recreates the MMR container when the image or the compose file has changed
# since it was created. A newcomer's "start" typed beside a running stack must
# not do that: here a stack that is already up is not handed to compose at
# all. (Rebuilding and recreating is what -g is for.)
start_stack() {
    if _stack_is_up; then
        echo "IB Gateway + MMR containers are already running — left exactly as they are"
        echo "  (nothing built, pulled or recreated; './docker.sh -g' rebuilds and recreates the stack)."
        echo ""
        return 0
    fi
    up
}

# Force-recreate fails when other compose services (e.g. mmr_mmr_1 from a
# previous `./docker.sh -u`) still exist with `depends_on: ib-gateway` —
# podman/docker refuse to remove ib-gateway while a dependent is around,
# leaving the old ib-gateway stopped and nothing listening on 7497/7496.
# Sweep dependents before recreating. The MMR container may be the live
# trading stack, so it is stopped (SIGTERM, then STOP_GRACE_SECONDS) before it
# is removed — this was a bare `rm -f`, i.e. SIGKILL.
_remove_mmr_dependents() {
    _stop_and_remove $($RUNTIME ps -aq --filter "name=mmr[-_]mmr" 2>/dev/null)
}

ib_only() {
    check_env
    print_api_keys
    echo "Pulling latest IB Gateway image..."
    $COMPOSE -f "$BUILDDIR/docker-compose.yml" pull ib-gateway
    echo ""
    echo "Starting IB Gateway only (for local development)..."
    echo ""
    _remove_mmr_dependents
    # Force recreate so .env changes are always picked up
    $COMPOSE -f "$BUILDDIR/docker-compose.yml" up -d --force-recreate ib-gateway
    echo ""
    source "$BUILDDIR/.env"
    # Host-side port the user connects to. docker-compose.yml maps
    # 7496->container:4003 (live) and 7497->container:4004 (paper).
    # IB Gateway itself listens on 4001/4002 internally; gnzsnz's socat
    # forwards 4003/4004 -> 4001/4002. Don't echo the internal ports —
    # nothing on the host can reach them.
    local ib_port
    if [ "${TRADING_MODE:-paper}" = "paper" ]; then
        ib_port=7497
    else
        ib_port=7496
    fi
    echo "IB Gateway running."
    echo "  API:  localhost:$ib_port (${TRADING_MODE:-paper})"
    print_vnc_url "  "
    echo ""
    echo "Configure your local trader.yaml:"
    echo "  ib_server_address: 127.0.0.1"
    echo "  ib_server_port: $ib_port"
    echo ""
    echo "Or run services directly:"
    echo "  python3 -m trader.trader_service"
    echo "  python3 -m trader.strategy_service"
    echo "  python3 -m trader.mmr_cli"
}

restart_ib() {
    echo "Restarting IB Gateway container..."
    # Same dependent-container guard as ib_only(): podman/docker won't
    # recreate ib-gateway while a container with `depends_on: ib-gateway`
    # exists, even if it's stopped. Removing it takes the whole trading stack
    # down, so remember whether it was running and bring it back — until
    # 2026-11-05 this printed "IB Gateway restarted." and left MMR gone.
    local mmr_was_running=""
    if [[ -n "$($RUNTIME ps -q --filter "name=mmr[-_]mmr" 2>/dev/null)" ]]; then
        mmr_was_running=1
    fi
    _remove_mmr_dependents
    $COMPOSE -f "$BUILDDIR/docker-compose.yml" up -d --force-recreate ib-gateway
    echo ""
    echo "IB Gateway restarted."
    if [[ -n "$mmr_was_running" ]]; then
        echo "Recreating the MMR container (it depends on ib-gateway, so it had to be removed)..."
        if ! $COMPOSE -f "$BUILDDIR/docker-compose.yml" up -d mmr; then
            echo "ERROR: MMR container did not come back — the trading stack is DOWN. Run ./docker.sh -u" >&2
            exit 1
        fi
        echo "MMR restarting. Services answer RPC in ~30s; tick flow takes ~2-3 min —"
        echo "then run: mmr verify"
    else
        echo "Note: the MMR container was not running before; start the stack with ./docker.sh -u"
    fi
}

# Bring up the sibling news scraper docker stack at $NEWS_DIR (default
# ~/dev/scraper). Used by the `news` skill (skills/news/) which talks to
# the news service over http://127.0.0.1:8089. Idempotent — leans on
# scraper/docker.sh -u, which itself reuses any already-running container.
#
# Why we don't call scraper/docker.sh -g here: that command tails compose
# logs (`compose logs -f`) at the end and never returns, which would
# block this script. If the user wants a clean rebuild they can run
# `cd $NEWS_DIR && ./docker.sh -g` directly.
news_up() {
    if [[ ! -d "$NEWS_DIR" ]]; then
        echo "Error: NEWS_DIR=$NEWS_DIR not found."
        echo "  Clone the scraper repo to ~/dev/scraper, or set NEWS_DIR=/path/to/scraper."
        exit 1
    fi
    if [[ ! -x "$NEWS_DIR/docker.sh" ]]; then
        echo "Error: $NEWS_DIR/docker.sh not found or not executable."
        exit 1
    fi
    echo ""
    echo "Bringing up news scraper stack at $NEWS_DIR..."
    ( cd "$NEWS_DIR" && ./docker.sh -u )
    local rc=$?
    if [[ $rc -ne 0 ]]; then
        echo "news startup failed (rc=$rc) — try: cd $NEWS_DIR && ./docker.sh -g"
        exit $rc
    fi
    echo ""
    echo "News service is up. Health check:"
    echo "  curl http://127.0.0.1:8089/v1/health"
    echo ""
    echo "Manage from $NEWS_DIR:"
    echo "  ./docker.sh -l   # logs"
    echo "  ./docker.sh -e   # shell"
    echo "  ./docker.sh -d   # stop"
}

down() {
    echo "Stopping all containers..."
    # -t: compose's default is 10s between SIGTERM and SIGKILL, which is about
    # what start_services.sh's cleanup needs just to wait for the services. If this
    # compose does not take -t, the sweep below stops what is left, with the
    # same grace.
    $COMPOSE -f "$BUILDDIR/docker-compose.yml" down -t "$STOP_GRACE_SECONDS" 2>/dev/null || true
    # Remove stale network to avoid label mismatch errors (podman/docker-compose compat)
    _stop_and_remove $($RUNTIME ps -a -q --filter network=mmr_default 2>/dev/null)
    $RUNTIME network rm mmr_default 2>/dev/null || true
}

_snapshot_tool() {
    # Run the current snapshot implementation without starting any service or
    # gateway. The app image supplies DuckDB; the mounted module also supports
    # recovery before the rebuilt image has been deployed.
    $COMPOSE -f "$BUILDDIR/docker-compose.yml" run --rm --no-deps \
        --entrypoint python \
        -v "$BUILDDIR/trader/data/db_backup.py":/tmp/mmr_snapshot.py:ro \
        mmr /tmp/mmr_snapshot.py "$@"
}

backup() {
    # Snapshot DuckDBs AND the operational SQLite journal into the host directory.
    local name="$BACKUP_NAME"

    # Preferred path: if mmr-mmr-1 is running, take a CLEAN in-DB snapshot via the
    # container — no downtime. DuckDB `COPY FROM DATABASE` (in `mmr data backup`)
    # produces a consistent, compacted copy even while the services write, so we
    # no longer need to stop the daemon like the old plain-cp path did.
    if [[ -n "$($RUNTIME ps -q -f name=mmr-mmr-1 2>/dev/null)" ]]; then
        echo "Clean in-DB snapshot via running container (no downtime)..."
        if [[ -n "$name" ]]; then
            $RUNTIME exec mmr-mmr-1 mmr data backup --name "$name"
        else
            $RUNTIME exec mmr-mmr-1 mmr data backup --keep 30
        fi
        echo "Backup complete → $HOME/.local/share/mmr/backups/"
        return
    fi

    # An unclean stop can leave committed SQLite data in -wal. The online
    # backup API replays it even when no service is running; plain cp does not.
    echo "Container not running — snapshot databases and execution journal..."
    if [[ -n "$name" ]]; then
        _snapshot_tool backup /home/trader/.local/share/mmr/data \
            /home/trader/.local/share/mmr/backups --config-dir /home/trader/.config/mmr --name "$name"
    else
        _snapshot_tool backup /home/trader/.local/share/mmr/data \
            /home/trader/.local/share/mmr/backups --config-dir /home/trader/.config/mmr --keep 30
    fi
    echo "Backup complete → $HOME/.local/share/mmr/backups/"
}

# Seed an EMPTY named volume from the newest host backup (backups/latest) before
# the containers start. Without this, a lost/reset volume would restart from
# whatever the image happened to seed — the "stale seed" trap. Never overwrites a
# volume that already has data; no-ops when there's no latest backup.
seed_db_if_empty() {
    local vol="$MMR_DB_VOLUME"
    local latest_link="$HOME/.local/share/mmr/backups/latest"
    local latest
    latest=$(cd -P "$latest_link" 2>/dev/null && pwd) || return 0
    [[ -n "$latest" && -d "$latest" ]] || return 0
    local has_db
    has_db=$($RUNTIME run --rm -v "$vol":/v alpine sh -c \
        'for f in /v/*.duckdb /v/*.sqlite3; do [ ! -e "$f" ] || { echo yes; exit; }; done; echo no')
    if [[ "$has_db" == "yes" ]]; then
        return 0   # volume already populated — NEVER overwrite live data
    fi

    echo "Named volume '$vol' is empty — seeding from newest backup $latest ..."
    _snapshot_tool restore /home/trader/.local/share/mmr/backups/latest \
        /home/trader/.local/share/mmr/data
    echo "Seed complete. Opening trades remain blocked until broker reconciliation is acknowledged."
}

clean() {
    echo "Stopping and removing all containers and images..."
    $COMPOSE -f "$BUILDDIR/docker-compose.yml" down --rmi all --volumes 2>/dev/null || true
}

force_clean() {
    clean
    echo "Cleaning build cache..."
    if [[ "$RUNTIME" == "docker" ]]; then
        docker builder prune --force
    else
        podman system prune --force
    fi

    # Host data is bind-mounted, so docker-level cleanup NEVER touches it —
    # if the user asked for force-clean they probably want a true reset, so
    # confirm the scope and wipe. Skipping when MMR_FORCE_CLEAN_KEEP_DATA=1
    # lets CI/automation keep the "build-cache-only" behaviour if needed.
    if [ "${MMR_FORCE_CLEAN_KEEP_DATA:-0}" = "1" ]; then
        echo "MMR_FORCE_CLEAN_KEEP_DATA=1 — keeping host data at $MMR_DATA_DIR"
        echo "                              and the DuckDB volume $MMR_DB_VOLUME"
        return
    fi

    # The live DuckDBs are in the external named volume, NOT under $MMR_DATA_DIR,
    # so `clean` can no longer take them (that is the point of `external: true`).
    # force-clean is the one path that removes them, and it must be as explicit as
    # the host-data wipe — this is the live trading database.
    local db_present=0
    if $RUNTIME volume inspect "$MMR_DB_VOLUME" >/dev/null 2>&1; then
        db_present=1
    fi
    if [ ! -d "$MMR_DATA_DIR" ] && [ "$db_present" = "0" ]; then
        return
    fi

    echo ""
    echo "=============================================================="
    echo "  WIPE HOST DATA + TRADING DATABASE?"
    echo "=============================================================="
    if [ -d "$MMR_DATA_DIR" ]; then
        echo "  Host data — sweeps, backtest runs, proposals, universes,"
        echo "  downloaded OHLCV history, IB session state, logs, AND the"
        echo "  DB backups that disaster-recovery seeds from:"
        echo ""
        echo "    $MMR_DATA_DIR  ($(_human_size "$MMR_DATA_DIR"))"
        echo ""
    fi
    if [ "$db_present" = "1" ]; then
        echo "  The LIVE DuckDB volume (mmr.duckdb + mmr_history.duckdb):"
        echo ""
        echo "    volume $MMR_DB_VOLUME"
        echo ""
    fi
    echo "  This is NOT recoverable. Container images + build cache are"
    echo "  already gone at this point; skipping now leaves the data and"
    echo "  the database behind for a fresh rebuild on next start."
    echo ""
    echo "  Take a snapshot first with './docker.sh -B <name>' if unsure."
    echo ""
    read -p "Type 'DELETE' to confirm (anything else aborts): " confirm
    if [ "$confirm" = "DELETE" ]; then
        if [ -d "$MMR_DATA_DIR" ]; then
            echo "Removing $MMR_DATA_DIR..."
            rm -rf "$MMR_DATA_DIR"
            echo "Host data wiped."
        fi
        if [ "$db_present" = "1" ]; then
            echo "Removing volume $MMR_DB_VOLUME..."
            # Containers are already down at this point (clean ran first); if one
            # somehow still holds the volume, report it rather than dying under
            # errexit and skipping the summary.
            if $RUNTIME volume rm "$MMR_DB_VOLUME" >/dev/null 2>&1; then
                echo "DuckDB volume wiped."
            else
                echo "Could not remove $MMR_DB_VOLUME (still in use?) — remove it" >&2
                echo "manually with: $RUNTIME volume rm $MMR_DB_VOLUME" >&2
            fi
        fi
    else
        echo "Keeping host data + DuckDB volume."
        echo "(Tip: MMR_FORCE_CLEAN_KEEP_DATA=1 skips this prompt.)"
    fi
}

logs() {
    $COMPOSE -f "$BUILDDIR/docker-compose.yml" logs -f
}

exec_in() {
    CONTID="$($RUNTIME ps -aqf name=mmr-mmr)"
    if [[ -z "$CONTID" ]]; then
        CONTID="$($RUNTIME ps -aqf name=mmr_mmr || true)"
    fi
    if [[ -z "$CONTID" ]]; then
        echo "Can't find running MMR container"
        exit 1
    fi
    echo "Exec'ing into MMR container ($CONTID)..."
    # `exec` replaces the docker.sh process with the runtime exec, so when
    # the user types `exit` inside the container shell, the (now-replaced)
    # script process simply ends — no chance for a stale stdin byte from
    # the `-it` TTY teardown to be re-parsed by bash as a command. This
    # was the root cause of the post-exit `ader: command not found`
    # error on line 688: any byte the TTY layer dropped (e.g. losing the
    # `tr` of `trader@...$` from the container's last prompt) was being
    # fed back into bash's script parser, which dutifully tried to run
    # "ader" as a command on whatever line happened to be next in the
    # dispatch. Replacing the process eliminates the entire window.
    exec $RUNTIME exec -it -u trader -w /home/trader/mmr "$CONTID" bash -l
}

# The error trader_service last stopped with, account numbers cut short; nothing
# when it has not stopped, or has come up since. The container log keeps every
# start of the container, so only the last minutes are read.
trader_startup_error() {
    { $RUNTIME logs --since 5m mmr-mmr-1 2>&1 || true; } | LC_ALL=C awk '
        /trading mode verified/                             { said = ""; last = "" }
        /^[A-Za-z_][A-Za-z0-9_.]*(Error|Exception): /       { said = $0 }
        /^\[supervise\] trader_service exited/              { last = said; said = "" }
        END                                                 { if (last != "") print substr(last, 1, 600) }
    ' | mask_accounts
}

# Set by wait_for_healthy when trader_service refuses the account it was given:
# no waiting and no check of the stack changes that, only .env does.
TRADER_REFUSED=""

wait_for_healthy() {
    # `up -d` returns as soon as the containers are STARTED, which is not the
    # same as usable: start_services.sh staggers the three service launches and the
    # compose healthcheck allows a 240s start_period. Observed ~45s to green.
    # The old `-g` slept 3s and handed over a prompt where RPC wasn't answering
    # yet, so `mmr verify` / `status` failed for reasons that looked like bugs.
    local timeout="${MMR_GO_HEALTH_TIMEOUT:-300}"
    local waited=0 status="" why=""
    echo "Waiting for MMR services to report healthy (timeout ${timeout}s)..."
    while [ "$waited" -lt "$timeout" ]; do
        status="$($RUNTIME inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' \
                 mmr-mmr-1 2>/dev/null || echo missing)"
        case "$status" in
            healthy) echo "  healthy after ${waited}s"; return 0 ;;
            none)    echo "  container has no healthcheck — skipping wait"; return 0 ;;
            missing) echo "  container not found yet..." ;;
        esac
        why="$(trader_startup_error)"
        case "$why" in
            *"IB returned no managed accounts"*) ;;         # the gateway's login may still be on its way
            *"AccountNotPinnedError: SAFETY"*)
                TRADER_REFUSED="$why"
                echo "  trader_service refuses to start (after ${waited}s) - not waiting any longer" >&2
                return 1
                ;;
        esac
        sleep 5
        waited=$((waited + 5))
        # Progress every 30s so a slow start doesn't look like a hang.
        if [ $((waited % 30)) -eq 0 ]; then
            echo "  still ${status} (${waited}s)"
        fi
    done
    echo "  NOT healthy after ${timeout}s (last status: ${status})" >&2
    return 1
}

verify_stack() {
    # Prefer the HOST cli: it exercises the host->container ZMQ path that day-to-day
    # use actually depends on (ports are mapped to 127.0.0.1), so a mapping problem
    # shows up here instead of days later. Falls back to the in-container CLI when
    # the host toolchain isn't available. Override wholesale with $MMR_VERIFY_CMD.
    if [ -n "${TRADER_REFUSED:-}" ]; then
        return 1                # nothing to verify: print_go_next_steps says why
    fi
    echo ""
    if [ -n "${MMR_VERIFY_CMD:-}" ]; then
        echo "Verifying via \$MMR_VERIFY_CMD..."
        $MMR_VERIFY_CMD && return 0 || return 1
    fi
    if command -v uv &> /dev/null; then
        echo "Verifying trade-readiness from the HOST (host->container RPC)..."
        # Mirrors the usual host `mmr` shell function. The venv override is only
        # applied when that venv exists (setting it empty would point uv at ""),
        # so a plain `uv sync` layout still works. `if` not `&&` — a bare
        # `[ -d x ] && v=y` returns 1 when the test fails, which errexit would
        # turn into an abort right here.
        # Tick flow needs ~2-3 min after a (re)start before verify can pass —
        # strategies load progressively and market-data lines subscribe late.
        # Retry ONLY when tick_flow is the sole failing check; anything else
        # is reported at once. (2026-11-05: -g declared a cold stack FAILED.)
        local ok=1 attempt=1 attempts="${MMR_VERIFY_ATTEMPTS:-4}" out
        while : ; do
            ok=0
            if [ -d "$HOME/.cache/mmr-venv" ]; then
                out="$(UV_PROJECT_ENVIRONMENT="$HOME/.cache/mmr-venv" \
                    uv run --project "$BUILDDIR" python -m trader.mmr_cli verify 2>&1)" || ok=1
            else
                out="$(uv run --project "$BUILDDIR" python -m trader.mmr_cli verify 2>&1)" || ok=1
            fi
            echo "$out"
            if [ "$ok" = "0" ]; then
                return 0
            fi
            if ! echo "$out" | grep -q 'FAIL' || echo "$out" | grep -E 'FAIL' | grep -vq 'tick_flow' \
                    || [ "$attempt" -ge "$attempts" ]; then
                break
            fi
            echo "tick flow still warming up (attempt $attempt/$attempts) — re-verifying in ${MMR_VERIFY_RETRY_S:-45}s..."
            sleep "${MMR_VERIFY_RETRY_S:-45}"
            attempt=$((attempt + 1))
        done
        # A host-side failure can mean the stack is fine but the host toolchain
        # isn't — retry inside the container to tell those two apart.
        echo ""
        echo "Host-side verify failed — retrying inside the container to isolate..." >&2
    fi
    echo "Verifying trade-readiness from INSIDE the container..."
    $RUNTIME exec -u trader -w /home/trader/mmr mmr-mmr-1 mmr verify
}

print_go_next_steps() {
    local ok="$1" why=""
    echo ""
    if [ "$ok" = "0" ]; then
        echo "Stack is up and trade-ready. You're on the HOST — run mmr from here:"
        echo "  mmr status | mmr portfolio | mmr strategies"
    elif [ -n "${TRADER_REFUSED:-}" ]; then
        echo "MMR did NOT start: trader_service refuses the account it was given. It says:"
        echo ""
        echo "  ${TRADER_REFUSED#*AccountNotPinnedError: }"
        echo ""
        echo "\"IB managed accounts\" are the ones the gateway's login has. To fix it:"
        echo "  1. In $BUILDDIR/.env set IB_ACCOUNT to one of those"
        echo "     (paper: DU..., with TRADING_MODE=paper; live: U..., with TRADING_MODE=live)."
        echo "     The numbers are cut short here. In full:"
        echo "       $RUNTIME logs mmr-mmr-1 2>&1 | grep SAFETY | tail -1"
        echo "  2. ./run.sh stop && ./run.sh start"
        echo "     (.env is read when the containers are created: `start` alone leaves these running)"
        return 0
    else
        why="$(trader_startup_error)"
        if [ -n "$why" ]; then
            echo "trader_service last stopped with:"
            echo "  $why"
            echo ""
        fi
        echo "Stack did NOT verify. Triage, in order:"
        echo "  ./docker.sh -l                      # container logs (both containers)"
        echo "  scripts/last_pulse.sh               # is either service still pulsing?"
        echo "  $RUNTIME logs mmr-mmr-1 | tail -50    # service startup errors"
        echo "  See docs/MONITORING.md for the escalation policy."
    fi
    echo ""
    echo "Shell into the container when you need it:  ./docker.sh -e"
    echo "  (or MMR_GO_SHELL=1 ./docker.sh -g to land there automatically)"
}

sync() {
    require_a_suite_pass
    echo "Syncing code directory to MMR container..."
    echo ""
    CONTID="$($RUNTIME ps -aqf name=mmr-mmr)"
    if [[ -z "$CONTID" ]]; then
      # try alternate name patterns
      CONTID="$($RUNTIME ps -aqf name=mmr_mmr || true)"
    fi
    if [[ -z "$CONTID" ]]; then
      echo "Can't find running MMR container"
      exit 1
    fi
    echo "container id: $CONTID"

    RSYNC_RSH="$RUNTIME exec -i"
    rsync -e "$RSYNC_RSH" -av --delete $BUILDDIR/ $CONTID:/home/trader/mmr/ --exclude='.git' --filter="dir-merge,- .gitignore"
}

# What `-a` must never copy into the container. `-s` skips everything in
# .gitignore; `-a` exists to include untracked working files, and until now
# that included .env (the IB login) and docs/OPERATIONAL_STATE.md (live
# positions, account state). Mirrors the secrets / local-state / tooling
# entries of .dockerignore, which keeps the same files out of the image.
#
# rsync semantics that matter here: the first matching rule wins, so the
# include for the .env.example template must come before the .env.* exclude;
# a pattern without a slash matches at any depth (a copy of .env in a
# subdirectory is caught too); and an excluded path is also protected from
# --delete, so nothing already in the container is removed by these rules —
# including a .env that an earlier `-a` put there (delete that one by hand,
# or rebuild the image).
SYNC_ALL_FILTERS=(
    --exclude='.git'
    --include='.env.example'
    --exclude='.env'
    --exclude='.env.*'
    --exclude='secrets.env'
    --exclude='*.secrets'
    --exclude='docs/OPERATIONAL_STATE.md'
    --exclude='.venv'
    --exclude='.cache'
    --exclude='.mypy_cache'
    --exclude='.pytest_cache'
    --exclude='/mutants'
    --exclude='.devcontainer'
    --exclude='.vscode'
    --exclude='.claude'
)

sync_all() {
    require_a_suite_pass
    echo "Syncing entire mmr directory to MMR container..."
    echo "  (never copied: .env*, secrets.env, *.secrets, docs/OPERATIONAL_STATE.md, .git, .venv, caches)"
    echo ""
    CONTID="$($RUNTIME ps -aqf name=mmr-mmr)"
    if [[ -z "$CONTID" ]]; then
      CONTID="$($RUNTIME ps -aqf name=mmr_mmr || true)"
    fi
    if [[ -z "$CONTID" ]]; then
      echo "Can't find running MMR container"
      exit 1
    fi
    echo "container id: $CONTID"

    RSYNC_RSH="$RUNTIME exec -i"
    rsync -e "$RSYNC_RSH" -av --delete $BUILDDIR/ $CONTID:/home/trader/mmr/ "${SYNC_ALL_FILTERS[@]}"
}

echo "action: build=$b clean=$c force=$f up=$u down=$d sync=$s sync_all=$a go=$g start=$S logs=$l exec=$e ib-only=$i restart-ib=$r news=$n backup=$B${BACKUP_NAME:+($BACKUP_NAME)} | runtime: $RUNTIME"

# First of all, for every action that starts MMR on what .env says.
if [[ $u == "y" || $g == "y" || $S == "y" || $r == "y" ]]; then
    check_account
fi

if [[ $b == "y" ]]; then
    build
fi
if [[ $d == "y" ]]; then
    down
fi
if [[ $c == "y" ]]; then
    clean
fi
if [[ $f == "y" ]]; then
    force_clean
fi
if [[ $u == "y" ]]; then
    up
fi
if [[ $i == "y" ]]; then
    ib_only
fi
if [[ $r == "y" ]]; then
    restart_ib
fi
if [[ $n == "y" ]]; then
    news_up
fi
if [[ $s == "y" ]]; then
    sync
fi
if [[ $a == "y" ]]; then
    sync_all
fi
if [[ $l == "y" ]]; then
    logs
fi
if [[ $e == "y" ]]; then
    exec_in
fi
if [[ $g == "y" ]]; then
    build
    down 2>/dev/null || true
    up
    echo ""
    # Wait for readiness, then answer the only question that matters after a
    # rebuild — "did it come up trade-ready?" — instead of handing over a prompt
    # and leaving the operator to remember to ask. errexit is off for these two
    # so a FAIL still reaches print_go_next_steps with triage pointers.
    go_ok=0
    wait_for_healthy || go_ok=1
    verify_stack || go_ok=1
    print_go_next_steps "$go_ok"
    # Deliberately does NOT exec into the container by default: `mmr` is normally
    # run from the host (ZMQ ports are mapped to 127.0.0.1), so a container shell
    # is a detour. `-e` gives it on demand; MMR_GO_SHELL=1 restores the old
    # land-in-a-shell behaviour. NOTE exec_in replaces this process, so it must
    # stay last — anything after it never runs.
    if [ "${MMR_GO_SHELL:-0}" = "1" ]; then
        exec_in
    fi
    exit "$go_ok"
fi
if [[ $S == "y" ]]; then
    start_stack
    echo ""
    # As -g ends: is it trade-ready? errexit is off for these two so a FAIL
    # still reaches print_go_next_steps with its triage pointers.
    start_ok=0
    wait_for_healthy || start_ok=1
    verify_stack || start_ok=1
    print_go_next_steps "$start_ok"
    exit "$start_ok"
fi
if [[ $B == "y" ]]; then
    backup
fi
