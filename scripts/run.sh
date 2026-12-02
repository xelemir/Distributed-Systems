#!/usr/bin/env bash
# Start several ThreadChat nodes on this laptop, one tmux pane each.
#
#   BOOTSTRAP=1 scripts/run.sh S1 S2 client:alice client:bob
#   scripts/run.sh S1 -- --drop 0.3          # extra args after -- go to every server
#   scripts/run.sh S3 client:carol          # join an existing group
#
# Servers get fixed TCP ports 6001, 6002, ... and discover servers by broadcast.
# Clients use leader assignment by default (override with CONNECT=host:port).
#
# Stop everything:  tmux kill-session -t threadchat
set -euo pipefail

cd "$(dirname "$0")/.."
PY="${PYTHON:-.venv/bin/python}"
[ -x "$PY" ] || PY=python3
SESSION="${SESSION:-threadchat}"

nodes=()
server_args=()
while [ $# -gt 0 ]; do
  if [ "$1" = "--" ]; then shift; server_args=("$@"); break; fi
  nodes+=("$1"); shift
done
if [ ${#nodes[@]} -eq 0 ]; then
  sed -n '2,12p' "$0"; exit 1
fi
if tmux has-session -t "$SESSION" 2>/dev/null; then
  echo "tmux session '$SESSION' is already running: tmux attach -t $SESSION (or kill it first)"; exit 1
fi

commands=()
port=6001
first_server=1
for node in "${nodes[@]}"; do
  if [[ "$node" == client:* ]]; then
    continue
  fi
  bootstrap=""
  if [ "$first_server" = 1 ] && [ "${BOOTSTRAP:-0}" = 1 ]; then bootstrap="--bootstrap"; fi
  commands+=("$PY -m threadchat.server --name $node --tcp-port $port $bootstrap ${server_args[*]:-}")
  first_server=0
  port=$((port + 1))
done
connect_arg=""
if [ -n "${CONNECT:-}" ]; then connect_arg="--connect $CONNECT"; fi
for node in "${nodes[@]}"; do
  if [[ "$node" == client:* ]]; then
    commands+=("$PY -m threadchat.client --username ${node#client:} $connect_arg")
  fi
done

# Servers start first; clients wait a moment so the servers are listening.
tmux new-session -d -s "$SESSION" -x 220 -y 60
tmux send-keys -t "$SESSION" "${commands[0]}" Enter
for cmd in "${commands[@]:1}"; do
  if [[ "$cmd" == *threadchat.client* ]]; then cmd="sleep 1; $cmd"; fi
  tmux split-window -t "$SESSION"
  tmux send-keys -t "$SESSION" "$cmd" Enter
  tmux select-layout -t "$SESSION" tiled >/dev/null
done

if [ -n "${TMUX:-}" ]; then
  tmux switch-client -t "$SESSION"
else
  tmux attach -t "$SESSION"
fi
