#!/usr/bin/env bash
# Start several ThreadChat nodes on this laptop, one tmux pane each.
#
#   scripts/run.sh S1 S2 client:alice client:bob
#   scripts/run.sh S1 -- --drop 0.3          # extra args after -- go to every server
#
# Step 1: servers get fixed TCP ports 6001, 6002, ... and clients connect to the
# first server on this laptop (override with CONNECT=host:port). Once discovery
# (track A) works, clients will find a server by themselves.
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
first_server=""
for node in "${nodes[@]}"; do
  if [[ "$node" == client:* ]]; then
    continue
  fi
  commands+=("$PY -m threadchat.server --name $node --tcp-port $port ${server_args[*]:-}")
  [ -z "$first_server" ] && first_server="127.0.0.1:$port"
  port=$((port + 1))
done
connect="${CONNECT:-$first_server}"
for node in "${nodes[@]}"; do
  if [[ "$node" == client:* ]]; then
    [ -n "$connect" ] || { echo "no server to connect to: start one or set CONNECT=host:port"; exit 1; }
    commands+=("$PY -m threadchat.client --username ${node#client:} --connect $connect")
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
