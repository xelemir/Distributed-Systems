"""All tunable numbers in one place.

The values must match what the project form and the report promise, so change
them here only together with the report text.
"""

# Discovery: every server listens for broadcasts on this shared UDP port.
DISCOVERY_PORT = 50000

# Keep datagrams below a typical Wi-Fi MTU so they are never IP-fragmented.
MAX_DATAGRAM = 1200

# Upper bound for one framed TCP message (history snapshots can be large).
MAX_FRAME = 16 * 1024 * 1024

# Failure detection between servers (form: "heartbeats every second;
# three misses count as a failure").
HEARTBEAT_INTERVAL = 1.0
HEARTBEAT_MISSES = 3

# Client <-> server liveness (form: "clients ping their server every two seconds").
CLIENT_PING_INTERVAL = 2.0
CLIENT_TIMEOUT = 3 * CLIENT_PING_INTERVAL

# How long a blocking TCP connect to a peer may take before it counts as failed.
TCP_CONNECT_TIMEOUT = 2.0

# How long a client waits for the answer to one request.
REQUEST_TIMEOUT = 5.0

DEFAULT_CHANNEL = "general"
