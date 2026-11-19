# Dev log

One short entry per meeting or milestone, newest first. **Decisions** become the design justifications in the report; **Problems** become its challenges section.

Template:

```markdown
## YYYY-MM-DD - <title>
**Done**
- ...
**Decisions**
- <decision>: <one-line reason>
**Problems**
- ...
**Next**
- <owner>: ...
```

---

## 2026-11-19 - Step 1: skeleton and single-server chat
**Done**
- Repo skeleton (`threadchat/common`, `server`, `client`, `sim`), message catalogue for all requirements, UDP/broadcast/framed-TCP transport, event loop, fault injection, debug console.
- One server and several clients chat over TCP with the full CLI: post, `/reply` (indented threads), `/react`, `/edit`, `/delete` (author only), `/join`, `/leave`, `/history`, `/who`, `/quit`.
- Deterministic network simulator (loss, delay, reordering, crashes) for testing protocols without sockets.
- Broadcast spike: 3 processes sharing one UDP port on one Mac all receive every broadcast.
- 36 tests (unit, simulator, end-to-end).

**Decisions**
- Native processes, several per laptop, no Docker: Docker Desktop on macOS runs containers in a VM that never sees broadcasts from other laptops.
- A node is identified by UUID plus its address (`NodeAddr`), never by IP alone: several nodes share one laptop's IP, and ports are picked by the OS.
- Two UDP sockets per server (shared discovery port only for receiving broadcasts, own port for everything else): with `SO_REUSEPORT` a unicast datagram reaches only one of the processes sharing a port.
- One event-loop thread per node: protocol state needs no locks, which avoids race conditions.
- Components only use the `Env` interface: the same code runs on real sockets and in the simulator.
- A chat event's id is the client's request id: a resend after failover is a duplicate on every replica.
- Message text is limited to 600 bytes: one chat event plus vector clock fits in one datagram (≤ 1200 bytes).

**Problems**
- None yet. Broadcast on the iPhone hotspot across laptops and on Linux is still untested.

**Next**
- All: assign tracks A–D (see README), review the message catalogue together.
- All: run `scripts/spike_broadcast.py` on a Linux laptop and on 2 laptops on the hotspot.
- If the repo is private, add `ilche` as a GitHub collaborator; collect the feedback on the preliminary form from ILIAS.
