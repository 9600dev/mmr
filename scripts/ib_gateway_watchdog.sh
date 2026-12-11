#!/usr/bin/env bash
# Runs INSIDE the gateway, supervised by run.sh. No host scheduler or Docker
# socket is needed. Exit 42 requests a container restart through the existing
# restart policy; other errors keep monitoring without restarting the gateway.
#
# Two triggers, ONE restart path (one stamp, one cooldown, one exit):
#   api-port  Java's native API listener refuses a connection on three
#             consecutive checks;
#   upstream  the listener is UP and trader_service, connected through it,
#             states in $STATE_DIR/upstream_state that the gateway has been
#             logged out of IBKR for long enough: three consecutive checks of
#             ONE live, advancing statement.
# The second trigger is specified by trader/trading/gateway_recovery.py
# (watchdog_step / watchdog_gate / effective_policy); tests hold this file to
# it. A file in the state directory can ASK (upstream_state) and can WITHHOLD
# (hold). Only this container's environment can PERMIT.
set -u

PROBE=${1:-/home/ibgateway/scripts/mmr-healthcheck.sh}
STATE_DIR=${2:-${TWS_SETTINGS_PATH:-/home/ibgateway/tws_settings}/.mmr-recovery}
STATE_FILE=$STATE_DIR/last_restart
FAIL_THRESHOLD=3
CHECK_INTERVAL=300
RESTART_COOLDOWN=1800
failures=0

# ---- second trigger: logged out of IBKR while the API port is up -----------
UPSTREAM_FILE=$STATE_DIR/upstream_state      # trader_service's statement (read here)
HOLD_FILE=$STATE_DIR/hold                    # operator: exists = this trigger is held off
WATCHDOG_FILE=$STATE_DIR/watchdog_state      # what this monitor last concluded (information only)
RESTART_LOG=$STATE_DIR/restart_log           # one line per restart request (information only)
JTS_INI=$STATE_DIR/../jts.ini                # names the IBKR login server the gateway uses
UPSTREAM_CHECKS=3                            # consecutive checks of ONE advancing statement
UPSTREAM_REACH_CHECKS=2                      # ... the last two with IBKR's login server reachable
UPSTREAM_MAX_AGE=120                         # s; a statement further than this from our clock is not live
UPSTREAM_REACH_TIMEOUT=5
DRILL_INTERVAL_MIN=45                        # above trader_service's 30 s pulse, or no check sees it advance
# The same language as STATEMENT_PATTERN in trader/trading/gateway_recovery.py.
UPSTREAM_RE='^mmr-upstream-v1 state=(ok|down|partial|lost) mode=(paper|live) boot=([0-9a-f]{32}) spell=(0|[1-9][0-9]{0,8}) seq=([1-9][0-9]{0,9}) at=([1-9][0-9]{0,9}) since=(0|[1-9][0-9]{0,9}) held=(0|[1-9][0-9]{0,6}) need=([1-9][0-9]{1,4})$'
PEER_RE='^Peer=([A-Za-z0-9.-]{1,253}):([0-9]{1,5})$'

upstream_streak=0
upstream_boot=''
upstream_spell=0
upstream_seq=0
upstream_verdict=started
upstream_detail=''
reach=unknown
reach_target=''
reach_ok=0
would_reported=''
st_line=''; st_state=''; st_mode=''; st_boot=''; st_spell=0; st_seq=0; st_at=0; st_since=0; st_held=0; st_need=0

log() { printf '[gateway recovery] %s\n' "$*"; }
trap 'exit 0' TERM INT

# ---- which gateway is this, and what may the second trigger do -------------
case "${TRADING_MODE:-}" in
    paper|live|both) gateway_mode=$TRADING_MODE ;;
    *) gateway_mode=unknown ;;
esac
if [ "${DUAL_MODE:-no}" = yes ]; then gateway_mode=both; fi

UPSTREAM_POLICY=off          # restart | report | off
UPSTREAM_REASON=unknown-mode # armed | live-not-armed | set-report | set-off | invalid-setting | dual-mode | unknown-mode
case "$gateway_mode" in
    both) UPSTREAM_REASON=dual-mode ;;
    paper|live)
        case "${MMR_GATEWAY_UPSTREAM_RECOVERY:-}" in
            off) UPSTREAM_REASON=set-off ;;
            report) UPSTREAM_POLICY=report; UPSTREAM_REASON=set-report ;;
            ''|restart)
                # A setting made while on paper can never arm a live gateway by itself.
                if [ "$gateway_mode" = live ] && [ "${MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE:-}" != 1 ]; then
                    UPSTREAM_POLICY=report; UPSTREAM_REASON=live-not-armed
                else
                    UPSTREAM_POLICY=restart; UPSTREAM_REASON=armed
                fi
                ;;
            *) UPSTREAM_POLICY=report; UPSTREAM_REASON=invalid-setting ;;
        esac
        ;;
esac

# Drill only: a shorter check interval, on a single PAPER gateway and nowhere else.
drill=0
if [ -n "${MMR_GATEWAY_RECOVERY_DRILL_INTERVAL:-}" ]; then
    if [ "$gateway_mode" = paper ] && [[ "$MMR_GATEWAY_RECOVERY_DRILL_INTERVAL" =~ ^[1-9][0-9]{1,2}$ ]] \
            && [ "$((10#$MMR_GATEWAY_RECOVERY_DRILL_INTERVAL))" -ge "$DRILL_INTERVAL_MIN" ] \
            && [ "$((10#$MMR_GATEWAY_RECOVERY_DRILL_INTERVAL))" -le 300 ]; then
        CHECK_INTERVAL=$((10#$MMR_GATEWAY_RECOVERY_DRILL_INTERVAL))
        drill=1
    else
        log "MMR_GATEWAY_RECOVERY_DRILL_INTERVAL ignored (a single paper gateway only; ${DRILL_INTERVAL_MIN}..300 seconds)"
    fi
fi

log "monitor started: native API check every ${CHECK_INTERVAL}s; ${FAIL_THRESHOLD} failures before recovery"
case "$UPSTREAM_POLICY/$UPSTREAM_REASON" in
    restart/armed) log "IBKR-session recovery: ARMED on this $gateway_mode gateway (container restart when trader_service states the IBKR session lost: ${UPSTREAM_CHECKS} checks, shared ${RESTART_COOLDOWN}s cooldown)" ;;
    report/live-not-armed) log "IBKR-session recovery: REPORT ONLY on this live gateway (MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 arms it)" ;;
    report/set-report) log "IBKR-session recovery: REPORT ONLY (MMR_GATEWAY_UPSTREAM_RECOVERY=report)" ;;
    report/*) log "IBKR-session recovery: REPORT ONLY - MMR_GATEWAY_UPSTREAM_RECOVERY is not restart, report or off" ;;
    off/set-off) log "IBKR-session recovery: off (MMR_GATEWAY_UPSTREAM_RECOVERY=off)" ;;
    off/dual-mode) log "IBKR-session recovery: off (one monitor for two gateways)" ;;
    *) log "IBKR-session recovery: off (TRADING_MODE is not paper or live)" ;;
esac
if [ "$drill" -eq 1 ]; then
    log "DRILL: checks every ${CHECK_INTERVAL}s instead of 300s (MMR_GATEWAY_RECOVERY_DRILL_INTERVAL) - remove it when the drill is over"
fi

# The directory is this monitor's: trader_service writes its statement into it
# only when it exists (a directory it created under another uid could lock this
# monitor out of its own cooldown stamp). Failure here changes nothing below.
mkdir -p "$STATE_DIR" 2>/dev/null || true

# Information for trader_service and people (`mmr status` / `mmr verify`).
# Never read by this script and never part of a decision; a failed write is ignored.
publish_state() {
    local stamp temporary
    stamp=$(date +%s 2>/dev/null) || stamp=''
    if [[ ! "$stamp" =~ ^[0-9]{1,10}$ ]]; then stamp=0; fi
    if [ -d "$WATCHDOG_FILE" ]; then return 0; fi
    temporary=$(mktemp "$STATE_DIR/.watchdog_state.XXXXXX" 2>/dev/null) || return 0
    if printf 'mmr-watchdog-v1 at=%s gateway=%s policy=%s reason=%s interval=%s checks=%s verdict=%s\n' \
            "$((10#$stamp))" "$gateway_mode" "$UPSTREAM_POLICY" "$UPSTREAM_REASON" "$CHECK_INTERVAL" \
            "$upstream_streak" "$upstream_verdict" > "$temporary" 2>/dev/null \
            && chmod 0644 "$temporary" 2>/dev/null && mv -f "$temporary" "$WATCHDOG_FILE" 2>/dev/null; then
        return 0
    fi
    rm -f "$temporary" 2>/dev/null
    return 0
}

# One line per restart request (and per would-be request in report mode).
# Information only, best effort, and only ever a regular file: a FIFO of this
# name would block the monitor between the stamp and the exit.
record() {      # record ACTION NOW CHECKS
    local statement=-
    if [ "$cause" = upstream ]; then statement=$st_line; fi
    if [ -e "$RESTART_LOG" ] && [ ! -f "$RESTART_LOG" ]; then return 0; fi
    { printf 'mmr-restart-v1 at=%s cause=%s action=%s gateway=%s policy=%s checks=%s :: %s\n' \
        "$2" "$cause" "$1" "$gateway_mode" "$UPSTREAM_POLICY" "$3" "$statement" >> "$RESTART_LOG"; } 2>/dev/null || true
}

# Nothing is being counted any more. The reason is said when it CHANGES, not at
# every check: a trader_service that is down for a weekend is one line, not 576.
upstream_forget() {     # upstream_forget VERDICT [MESSAGE]
    upstream_streak=0; upstream_boot=''; upstream_spell=0; upstream_seq=0; reach_ok=0
    if [ -n "${2:-}" ] && [ "$1" != "$upstream_verdict" ]; then log "$2"; fi
    upstream_verdict=$1
}

# 0 valid (st_* set) | 1 no file | 2 not a statement. Only a regular file is
# ever opened (a FIFO would block this monitor, and with it the API-port
# trigger), and nothing is evaluated as arithmetic before the anchored pattern
# has matched the whole line.
read_statement() {
    local line='' extra=''
    if [ ! -e "$UPSTREAM_FILE" ] && [ ! -L "$UPSTREAM_FILE" ]; then return 1; fi
    if [ ! -f "$UPSTREAM_FILE" ] || [ ! -r "$UPSTREAM_FILE" ]; then return 2; fi
    {
        IFS= read -r line || return 2                           # one newline-terminated line ...
        if IFS= read -r extra || [ -n "$extra" ]; then return 2; fi   # ... and nothing after it
    } < "$UPSTREAM_FILE" 2>/dev/null || return 2
    # `read` never hands over a NUL byte: bash 4+ drops it and reads on, bash 3
    # stops at it. Either way a file with one inside would be read as a line it
    # does not hold. -d '' reads to the first NUL and succeeds only if there is one.
    if IFS= read -r -d '' extra < "$UPSTREAM_FILE" 2>/dev/null; then return 2; fi
    if [ "${#line}" -gt 200 ] || [[ ! "$line" =~ $UPSTREAM_RE ]]; then return 2; fi
    st_line=$line
    st_state=${BASH_REMATCH[1]}; st_mode=${BASH_REMATCH[2]}; st_boot=${BASH_REMATCH[3]}
    st_spell=$((10#${BASH_REMATCH[4]})); st_seq=$((10#${BASH_REMATCH[5]})); st_at=$((10#${BASH_REMATCH[6]}))
    st_since=$((10#${BASH_REMATCH[7]})); st_held=$((10#${BASH_REMATCH[8]})); st_need=$((10#${BASH_REMATCH[9]}))
    # The fields must tell one story, or the line is not a statement.
    if [ "$st_need" -lt 60 ] || [ "$st_need" -gt 86400 ]; then return 2; fi
    case "$st_state" in
        ok|down)
            if [ "$st_spell" -ne 0 ] || [ "$st_since" -ne 0 ] || [ "$st_held" -ne 0 ]; then return 2; fi ;;
        partial)
            if [ "$st_at" -lt "$st_held" ] || [ "$st_since" -ne $((st_at - st_held)) ]; then return 2; fi ;;
        lost)
            if [ "$st_spell" -lt 1 ] || [ "$st_at" -lt "$st_held" ] \
                    || [ "$st_since" -ne $((st_at - st_held)) ]; then return 2; fi ;;
    esac
    return 0
}

# Can this container open a TCP connection to the IBKR login server its own
# jts.ini names? If not, a restart could not log in either.
# Sets reach: ok | unreachable | unknown, and reach_target.
ibkr_reachable() {
    local line section='' host='' port='' result=0
    reach=unknown
    reach_target='(no Peer in jts.ini)'
    if [ ! -f "$JTS_INI" ] || [ ! -r "$JTS_INI" ]; then return 0; fi
    while IFS= read -r line || [ -n "$line" ]; do
        line=${line%$'\r'}
        case "$line" in
            \[*\]) section=$line ;;
        esac
        if [ "$section" = '[Communication]' ] && [[ "$line" =~ $PEER_RE ]]; then
            host=${BASH_REMATCH[1]}; port=${BASH_REMATCH[2]}
        fi
    done < "$JTS_INI" 2>/dev/null
    if [ -z "$host" ]; then return 0; fi
    reach_target="$host:$port"
    timeout -k 1 "$UPSTREAM_REACH_TIMEOUT" bash -c 'exec 3<>/dev/tcp/"$1"/"$2"' -- "$host" "$port" >/dev/null 2>&1 || result=$?
    case "$result" in
        0) reach=ok ;;
        1|124|137) reach=unreachable ;;
        *) reach=unknown ;;
    esac
    return 0
}

# 0 only when a restart should be requested for a lost IBKR session.
upstream_due() {
    local status=0 now age was=$upstream_streak
    if [ "$UPSTREAM_POLICY" = off ]; then upstream_verdict=off; return 1; fi
    read_statement || status=$?
    case "$status" in
        0) ;;
        1) upstream_forget no-statement; return 1 ;;        # an older trader_service, or none: silence
        *) upstream_forget invalid "IBKR-session statement unreadable or invalid; not counting"; return 1 ;;
    esac
    if [ "$st_mode" != "$gateway_mode" ]; then
        upstream_forget foreign "IBKR-session statement is from a $st_mode trader_service and this gateway is $gateway_mode; not counting"
        return 1
    fi
    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]{1,10}$ ]]; then
        upstream_forget clock "clock unavailable; IBKR-session statement not counted"
        return 1
    fi
    now=$((10#$now))
    age=$((now - st_at))
    if [ "$age" -gt "$UPSTREAM_MAX_AGE" ] || [ "$age" -lt "-$UPSTREAM_MAX_AGE" ]; then
        upstream_forget stale "IBKR-session statement is ${age}s from this clock (limit ${UPSTREAM_MAX_AGE}s): trader_service is not reporting, or the two clocks disagree; not counting"
        return 1
    fi
    if [ "$st_state" != lost ]; then
        if [ "$was" -gt 0 ]; then log "trader_service no longer reports the IBKR session lost ($st_state); count cleared"; fi
        upstream_forget "says-$st_state"
        return 1
    fi
    # One statement, seen advancing between this monitor's own checks: the
    # writer is alive and the spell unbroken, with no clock compared.
    if [ "$upstream_streak" -ge 1 ] && [ "$st_boot" = "$upstream_boot" ] && [ "$st_spell" -eq "$upstream_spell" ] \
            && [ "$st_seq" -gt "$upstream_seq" ]; then
        upstream_streak=$((upstream_streak + 1))
        if [ "$upstream_streak" -gt "$UPSTREAM_CHECKS" ]; then upstream_streak=$UPSTREAM_CHECKS; fi
    else
        upstream_streak=1
        reach_ok=0
    fi
    upstream_boot=$st_boot; upstream_spell=$st_spell; upstream_seq=$st_seq
    # Asked at every counted check, so that "reachable" has to have held from
    # one check to the next before anything is restarted.
    ibkr_reachable
    if [ "$reach" = ok ]; then
        reach_ok=$((reach_ok + 1))
        if [ "$reach_ok" -gt "$UPSTREAM_REACH_CHECKS" ]; then reach_ok=$UPSTREAM_REACH_CHECKS; fi
    else
        reach_ok=0
    fi
    upstream_verdict=counting
    log "trader_service reports the IBKR session lost for ${st_held}s with the API port up (acts at ${st_need}s; $upstream_streak/$UPSTREAM_CHECKS checks; IBKR login server: $reach)"
    if [ "$upstream_streak" -lt "$UPSTREAM_CHECKS" ] || [ "$st_held" -lt "$st_need" ]; then return 1; fi
    if [ -e "$HOLD_FILE" ] || [ -L "$HOLD_FILE" ]; then
        upstream_verdict=held
        log "held off by the operator ($HOLD_FILE exists); not intervening"
        return 1
    fi
    case "$reach" in
        ok) ;;
        unreachable)
            upstream_verdict=unreachable
            log "IBKR login server $reach_target is not reachable from the gateway container: a restart could not log in; not intervening"
            return 1
            ;;
        *)
            upstream_verdict=reach-unknown
            log "cannot tell whether IBKR is reachable $reach_target; not intervening"
            return 1
            ;;
    esac
    if [ "$reach_ok" -lt "$UPSTREAM_REACH_CHECKS" ]; then
        upstream_verdict=settling
        log "IBKR login server $reach_target has only just become reachable: the gateway gets one more check to recover by itself; not intervening"
        return 1
    fi
    upstream_detail="spell ${st_boot:0:8}/$st_spell since $st_since lost ${st_held}s"
    upstream_verdict=due
    return 0
}

# The shared block below said no, to EITHER trigger: say so in the monitor's
# state too. trader_service tells the operator what the watchdog will do from
# this verdict. Left at api-port-closed, a port restart that an invalid stamp
# refuses for good read "its API-port trigger restarts the gateway after three
# such checks".
declined() {    # declined VERDICT
    upstream_verdict=$1
    publish_state
}

publish_state
while true; do
    # Also gives a fresh login five minutes before the first observation.
    if ! sleep "$CHECK_INTERVAL"; then
        log "monitor timer failed; not intervening"
        exit 2
    fi
    result=0
    bash "$PROBE" >/dev/null 2>&1 || result=$?
    cause=api-port
    case "$result" in
        0)
            if [ "$failures" -gt 0 ]; then log "native API listener recovered"; fi
            failures=0
            # The API port is up. Is the IBKR session behind it gone?
            if upstream_due; then
                cause=upstream
            else
                publish_state
                continue
            fi
            ;;
        1)
            failures=$((failures + 1))
            # A closed API port is the first trigger's state alone: trader_service
            # has no socket to speak through, so nothing it wrote counts.
            upstream_forget api-port-closed
            ;;
        *)
            failures=0
            upstream_forget probe-unavailable
            publish_state
            log "probe unavailable (exit $result); failure streak cleared"
            continue
            ;;
    esac
    if [ "$cause" = api-port ]; then
        if [ "$failures" -gt "$FAIL_THRESHOLD" ]; then failures=$FAIL_THRESHOLD; fi
        log "native API listener unavailable ($failures/$FAIL_THRESHOLD checks)"
        publish_state
        if [ "$failures" -lt "$FAIL_THRESHOLD" ]; then continue; fi
    fi

    # Never evaluate unchecked file contents as Bash arithmetic. A bad state
    # file, missing clock, or failed persistence cannot authorize a restart.
    last_restart=0
    if [ -e "$STATE_FILE" ]; then
        # (-f: a FIFO of that name would block the monitor for ever.)
        if [ ! -f "$STATE_FILE" ] || ! last_restart=$(cat "$STATE_FILE") || [[ ! "$last_restart" =~ ^[0-9]{1,10}$ ]]; then
            log "invalid restart state; not intervening"
            declined bad-restart-state
            continue
        fi
        last_restart=$((10#$last_restart))
    fi
    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]{1,10}$ ]]; then
        log "clock unavailable; not intervening"
        declined clock
        continue
    fi
    now=$((10#$now))
    # A backwards wall-clock jump conservatively retains the cooldown.
    if [ "$last_restart" -gt 0 ] && [ $((now - last_restart)) -lt "$RESTART_COOLDOWN" ]; then
        log "restart suppressed by ${RESTART_COOLDOWN}s cooldown"
        declined cooldown
        continue
    fi
    if [ "$cause" = upstream ] && [ "$UPSTREAM_POLICY" != restart ]; then
        # Everything else said "restart". Said at every check while it lasts;
        # recorded once per spell.
        log "REPORT ONLY ($UPSTREAM_REASON): IBKR session lost with the API port up ($upstream_detail); a restart would be requested now; not intervening"
        if [ "$would_reported" != "$st_boot/$st_spell" ]; then
            would_reported="$st_boot/$st_spell"
            record would-restart "$now" "$upstream_streak"
        fi
        declined would-restart
        continue
    fi

    if ! mkdir -p "$STATE_DIR" || ! temporary=$(mktemp "$STATE_DIR/.last_restart.XXXXXX"); then
        log "restart state unavailable; not intervening"
        declined restart-state-unavailable
        continue
    fi
    if ! printf '%s\n' "$now" > "$temporary" || ! mv -f "$temporary" "$STATE_FILE"; then
        rm -f "$temporary"
        log "cannot persist restart cooldown; not intervening"
        declined restart-state-unavailable
        continue
    fi
    if [ "$cause" = upstream ]; then
        record restart "$now" "$upstream_streak"
        upstream_verdict=restart-requested
        publish_state
        log "IBKR session lost with the API port up ($upstream_detail; $upstream_streak checks); requesting gateway container restart"
    else
        record restart "$now" "$failures"
        log "native API unavailable across three checks; requesting gateway container restart"
    fi
    exit 42
done
