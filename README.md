# ThreadChat

A replicated, threaded group chat for the command line. Distributed Systems, University of Stuttgart, Group 30.

3–5 servers find each other by UDP broadcast, elect a leader (LeLann-Chang-Roberts) and keep the same chat history through reliable causal multicast. Clients connect to any server and fail over when it crashes. A reply never appears before the message it answers, on any replica.

**Status: step 1.** One server and several clients chat over TCP with the full CLI. The foundation for discovery (track A), election and failure detection (B), causal multicast (C) and client failover (D) is in place.

## Setup (macOS and Linux)

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/python -m pytest          # all tests should pass
```

Python ≥ 3.11. For the launcher you also need `tmux` (`brew install tmux` / `apt install tmux`).

## Run

```bash
scripts/run.sh S1 client:alice client:bob       # one tmux pane per process
tmux kill-session -t threadchat                  # stop everything
```

Or by hand, one terminal each:

```bash
.venv/bin/python -m threadchat.server --name S1 --tcp-port 6001
.venv/bin/python -m threadchat.client --username alice --connect 127.0.0.1:6001
```

To connect from another laptop, use the server laptop's IP in `--connect`. The server prints it at startup. `--connect` is only needed until discovery (track A) is done.

**Client commands:** plain text posts to the current channel. Then `/reply <id> <text>`, `/react <id> <emoji>`, `/edit <id> <text>`, `/delete <id>`, `/join <channel>`, `/leave`, `/history`, `/who`, `/quit`. `<id>` is the short ID in brackets; 3 characters are enough.

**Server console** (type into the server's terminal):

| Command | Effect |
|---|---|
| `status` | Identity, view, clients, vector clock, faults |
| `drop 0.3` | Drop 30 % of outgoing datagrams |
| `delay S2 2000` | Delay datagrams to S2 by 2 s (`delay S2 0` = off) |
| `nofaults` | Clear all injected faults |
| `log` | Last events of the chat log |
| `crash` | Hard crash, no goodbye messages |
| `quit` | Stop cleanly |

Faults can also be set at startup: `--drop 0.3 --delay-to S2:2000`.

## Demo network

Use the iPhone hotspot. Broadcast is blocked on eduroam. Run several nodes per laptop on at least two laptops. Before the demo, and whenever the network changes, check broadcast on every laptop:

```bash
.venv/bin/python scripts/spike_broadcast.py --count 3 --duration 15   # same time on every laptop
```

Every process must hear every process on every laptop. On Linux, if nothing arrives from other laptops, the firewall may be blocking UDP, e.g. `sudo ufw allow 50000:50001/udp` plus the servers' ports (or `sudo ufw disable` during the demo).

## Rules for all code

1. **No libraries that implement a requirement** (course rule: "Do not use tools or middleware that already implements a requirement, e.g., ZooKeeper").
   - The runtime uses only the standard library plus `prompt_toolkit` (terminal UI only).
   - Banned: zeroconf/mDNS/SSDP, ZeroMQ, Pyro, gRPC, RabbitMQ/Kafka/Redis, Raft/Paxos/election libraries, RPC frameworks.
   - `pytest` and `tmux` are dev tools and are not part of the running system.
2. **A node is identified by `NodeAddr(uuid, name, ip, tcp_port, udp_port)`**, never by IP alone. Several nodes run on one laptop, and their ports are picked by the OS.
3. **Two UDP sockets per server.**
   - The shared discovery port (50000) is only for *receiving* broadcasts.
   - Everything else, including sending broadcasts, uses the node's own unicast port.
   - Reason: with `SO_REUSEPORT`, a unicast datagram to the shared port reaches only one process.
4. **One event-loop thread per node.** Socket threads, the console and timers only `post` to the loop. Protocol state (view, vector clock, hold-back queue, chat log) is only touched on the loop thread, so it needs no locks.
5. **Components only talk to an `Env`** ([threadchat/common/env.py](threadchat/common/env.py)): `on`, `send_udp`, `broadcast`, `send_tcp`, `call_later`, `cancel`, `now`, `self_addr`, `log`.
   - They never open sockets, start threads or read the clock.
   - This makes the same code run on real sockets (`RealEnv`) and in the deterministic simulator (`threadchat.sim.simulator.SimEnv`).
6. **A chat event's id is the client's request id.** Replicas drop duplicates by id, so resending after a failover is safe.
7. **Wall-clock time is for display only**, never for ordering.

All timing numbers promised in the report are in [threadchat/common/config.py](threadchat/common/config.py). All message types and their fields are in [threadchat/common/messages.py](threadchat/common/messages.py).

## Layout

```
threadchat/                  the Python package
  common/                    shared by server and client: ids, messages, framing, transport,
                             netinfo, faults, loop, env, view, chat, vclock, config, log
  server/                    node (wiring), client_handler, replicator, console, __main__
  client/                    session (connection, pending requests, last_vc), cli, render, __main__
  sim/                       deterministic network simulator: loss, delay, reordering, crashes
tests/
  unit/                      pure logic: framing, messages, view, chat log, event loop
  sim/                       protocol behaviour in the simulator (put election/multicast tests here)
  integration/               real sockets on loopback: server + clients end to end
scripts/                     run.sh (tmux launcher), spike_broadcast.py (broadcast check)
docs/
  DEVLOG.md                  one entry per meeting: done, decisions, problems, next
  forms/                     project form and report form (PDF)
lectures/                    course slides, not in git (each member keeps their own copy)
```

Run one test group with, e.g., `.venv/bin/python -m pytest tests/sim`.

## Where each track starts

| Track | Builds | Starting points |
|---|---|---|
| A: Discovery + view | `HELLO`/`WELCOME`/`VIEW`/`DISCOVER`, leader admits servers, `STATE_SNAPSHOT` | `env.broadcast`, `GroupView`, `ChatLog.to_list/from_list`, `ServerNode.view` |
| B: Election + failure detection | LCR state machine, heartbeats every 1 s, failed after 3 misses | `GroupView.successor(uuid, skip=...)`, `send_tcp(..., on_fail=...)`, `call_later`, `Simulator.crash` |
| C: Causal multicast | `CausalReplicator`: vector clocks, hold-back queue, NACKs, acks on heartbeats | replace `LocalReplicator` in [threadchat/server/replicator.py](threadchat/server/replicator.py); test with `Simulator.set_link(drop=..., delay=...)` |
| D: Client | discovery instead of `--connect`, failover, resending `pending` requests | [threadchat/client/session.py](threadchat/client/session.py) (`pending`, `last_vc`); session causality is already enforced by the server |

New protocol components get the `Env` in their constructor and register handlers with `env.on(MsgType.X, handler)`. Write simulator tests first, then wire the component into `ServerNode`.
