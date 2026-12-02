# ThreadChat

A replicated, threaded group chat for the command line. Distributed Systems, University of Stuttgart, Group 30.

3–5 servers find each other by UDP broadcast, elect a leader (LeLann-Chang-Roberts) and keep the same chat history through reliable causal multicast. Clients connect to any server and fail over when it crashes. A reply never appears before the message it answers, on any replica.

**Status.** Servers discover each other over UDP, transfer and catch up on chat history before admitting a joiner, and run LCR on startup, after each join and after a leader crash. Server recovery handles one crash at a time in a stable view or while a join is waiting for view acknowledgements. Servers replicate and confirm chat events in causal order. Clients discover an assigned server on startup and reconnect automatically while their observed chat state is recoverable.

## Setup (macOS and Linux)

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/python -m pytest          # all tests should pass
```

Python ≥ 3.11. For the launcher you also need `tmux` (`brew install tmux` / `apt install tmux`).

## Run

```bash
BOOTSTRAP=1 scripts/run.sh S1 client:alice client:bob   # one tmux pane per process
tmux kill-session -t threadchat                  # stop everything
```

Or by hand, one terminal each:

```bash
.venv/bin/python -m threadchat.server --name S1 --tcp-port 6001 --bootstrap
.venv/bin/python -m threadchat.client --username alice
```

Use `--bootstrap` exactly once when starting a new group. Start additional servers with their own names, e.g. `.venv/bin/python -m threadchat.server --name S2`. They discover the group without a server address. Enter `status` in each server console to see the same group view and leader after the election. For a multi-laptop launch, set `BOOTSTRAP=1` on the laptop starting the group and leave it unset elsewhere.

Clients on the same subnet discover a server automatically. Use `--connect HOST:PORT` for a direct connection, or `CONNECT=host:port` with the launcher. The server prints its address at startup. Use `--bcast` on a client to override its detected broadcast address.

**Client commands:** plain text posts to the current channel. Then `/reply <id> <text>`, `/react <id> <emoji>`, `/edit <id> <text>`, `/delete <id>`, `/join <channel>`, `/leave`, `/history`, `/who`, `/quit`. `<id>` is the short ID in brackets; 3 characters are enough.

**Server console** (type into the server's terminal):

| Command | Effect |
|---|---|
| `status` | Identity, discovered servers, group view, suspects, election round, clients, delivery clock, hold-back size, unconfirmed events, faults |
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
5. **Server protocol components only talk to an `Env`** ([threadchat/common/env.py](threadchat/common/env.py)): `on`, `send_udp`, `broadcast`, `send_tcp`, `forget_peer`, `call_later`, `cancel`, `now`, `self_addr`, `log`.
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
  server/                    node (wiring), discovery, membership, state_transfer, election,
                             failure_detector, client_handler, replicator, console, __main__
  client/                    discovery, session (connection, pending requests, last_vc),
                             cli, render, __main__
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
| A: Discovery + view | Server discovery, state transfer, leader-managed admission and client assignment are implemented | `Membership`, `SnapshotTransfer`, `CausalReplicator` |
| B: Election + failure detection | UDP heartbeats, TCP liveness checks and view repair cover a single crash in a stable view or during join acknowledgements. LCR elects the next leader after repair when needed | `FailureDetector`, `Membership`, `LcrElection` |
| C: Causal multicast | `CausalReplicator` implements Birman's ordering, NACK retries, cumulative ACKs and two-replica write confirmation | [replicator.py](threadchat/server/replicator.py) and `tests/sim/test_causal_multicast.py` |
| D: Client | Discovery, TCP/PING failover, causal login and replay of unanswered writes are implemented | [threadchat/client/session.py](threadchat/client/session.py) (`pending`, `last_vc`) |

New protocol components get the `Env` in their constructor and register handlers with `env.on(MsgType.X, handler)`. Write simulator tests first, then wire the component into `ServerNode`.

Server discovery follows practice 04, PDF pp. 10 and 18–22. Servers keep listening for `HELLO`, and those awaiting admission announce themselves once a second. The bootstrap flag addresses the ambiguity about silence on p. 27. Membership follows the leader-managed view described on pp. 11–12 and the versioning and deduplication discussion on p. 23. ThreadChat sends `WELCOME` to the new server and `VIEW` to the existing members, retrying unconfirmed messages once a second. The leader starts LeLann-Chang-Roberts (lecture 12, PDF pp. 5–6) after installing the view locally and receiving `VIEW_ACK` from every other member. The join path assumes one bootstrap server.

State transfer follows the membership and log-merge principles in lecture 13, PDF pp. 8 and 28. The leader sends a fixed confirmed prefix as numbered `STATE_SNAPSHOT` TCP frames with the original event timestamps. The joiner validates the full prefix before merging it, then sends `STATE_READY`. The leader includes the joiner in the next view and sends a fixed `STATE_TARGET` for the updates confirmed during transfer. The joiner uses the existing heartbeat and NACK mechanism to reach that target, then acknowledges the view. It accepts client logins after the election. Existing clients can continue chatting during transfer and catch-up.

Client discovery follows the reachability procedure in practice 04, PDF pp. 18–21 and 24. The client broadcasts `DISCOVER` with a lookup UUID and retries after each one-second timeout, up to three attempts. Only the leader answers directly with `DISCOVER_REPLY`, which carries the assigned TCP server and backups. ThreadChat maps the lookup UUID to the sorted membership, excluding current suspects, so repeated requests keep the same assignment while the eligible members stay the same. A joiner becomes eligible after catching up to its state target and completing the join election.

Client failover uses the `prev` rule and repeated update IDs from lecture 13, PDF pp. 22 and 26–27. After connection loss or a ping timeout, the client tries the cached backups, then rediscovers the group and can retry its last address. Login carries the current `last_vc`. The client replays unanswered writes with their original request IDs and timestamps after login succeeds. Each attempt to log in has a timeout, and the client reports a replica that cannot match the observed chat state while retaining the original frontier and pending writes.

`/who` uses the installed membership view (lecture 13, PDF pp. 6–8). Each server reads its active local sessions and counts replicated presence from other servers in that view. Keeping presence per server lets a user reconnect while old presence events can still be replayed from the causal log.

Server liveness follows the periodic heartbeat and timeout ideas in practice 04, PDF p. 23 and lecture 11, PDF p. 1. Every member sends UDP heartbeats once a second. Three missed intervals trigger an application-level TCP probe. ThreadChat removes an unreachable follower through the leader. When the leader fails, its successor in the old ring proposes the repaired view. The survivors must also suspect the old leader after their own probe, then acknowledge the repaired view before LCR starts.

During a join, the old leader first records the tentative view with its successor. If a server crashes while view acknowledgements are pending, the repair coordinator publishes a higher version based on the previous membership without the failed server. A live joiner keeps announcing itself and retries using a fresh snapshot. This handshake and the TCP probes are ThreadChat extensions based on membership and deterministic takeover in lecture 13, PDF pp. 6–8 and 16. Join recovery assumes one crash, connectivity among survivors, and at least one surviving member of the previous view.

Causal replication follows lecture 10, PDF pp. 86–110 (sequencing, ACKs and NACKs) and pp. 180–196 (Birman, Fig. 11.16). ThreadChat uses UDP unicast to the members of the view. Heartbeats advertise delivered vector-clock entries, so peers can request losses even after a sender goes quiet. Replicas keep the original timestamp with each event for retransmission and join catch-up. Oversized JSON events and ACK vectors use TCP. Run the servers with `--log-level DEBUG` to see gaps, retransmits and held messages.

Client visibility follows the replica-before-reply principle from lecture 13, PDF pp. 15–17. In a replicated group, a write reply, live event or history entry needs a second copy of the event and its causal predecessors. Heartbeats distinguish delivered events from the prefix known to have two copies. The second replica advertises that proof before the client-facing server publishes the event, so the last survivor can still serve it. The sender's original multicast or a retransmit from a replica that delivered the event also supplies evidence of a copy. Clients get the visible confirmed vector with replies and live events. A standalone server confirms locally until it first enters a multi-server view. After that, losing every peer leaves confirmed history readable and new writes waiting for a second copy. The guarantee covers one server-process crash among the in-memory replicas.
