# Diagnostics And Contract Prints

Every network started by `casper-devnet start` or MCP uses a single proxy
listener at `0.0.0.0:11100`. RPC, diagnostics, and contract prints share that
port; with `--port-offset`, it becomes `11100 + port_offset`.

| Path | Transport | Purpose |
| --- | --- | --- |
| `/rpc` | HTTP | JSON-RPC requests routed to a running sidecar. |
| `/diagnostics/node-1/` | WebSocket or HTTP POST | Commands forwarded to node 1's diagnostics Unix socket. |
| `/prints/node-1/` | WebSocket | Live contract print output from node 1. |

Replace `node-1` with the desired node. Paths also work without the trailing
slash. Publish Docker port `11100` to access all three services. The former
diagnostics port `32000` is no longer used. See [JSON-RPC proxy](json-rpc-proxy.md)
for RPC routing and logs.

## Contract Prints

Print capture depends on the actual node binary's capabilities. Asset source
and protocol version do not determine support:

| Node build | Contract print behavior |
| --- | --- |
| Packaged with `test-support` and the print-FD patch | Captured through the inherited pipe. |
| Custom upstream with `test-support` alone | Prints to the node's ordinary stdout log. |
| Custom upstream without `test-support` | The VM1 `casper_print` host function is unavailable. |
| Custom with `test-support` and the same patch | Captured through the inherited pipe. |

Before each invocation, the launcher queries the selected binary with
`--devnet-capabilities`, removing any ambient print-FD variable. Updated patched
nodes exit successfully and write a JSON object to stdout:

```json
{"print_fd":true}
```

`print_fd` is true only on Unix builds with `test-support`; patched builds
without that feature report false. The query runs before node initialization
and does not need a config file or an inherited FD. The launcher requires a
successful exit and a JSON boolean `print_fd: true`. Unknown JSON fields are
ignored. A missing/false capability, unknown flag, malformed response, or timeout
leaves capture disabled without preventing normal node startup. This checks
rebuilt custom binaries and new versions at upgrade boundaries without asset
metadata or matching error messages. Older patched binaries without the query
also run with capture disabled; rebuild the assets to advertise support.

For a supported binary, the launcher creates a separate inherited pipe and sets
the variable to the real writer fd on the child's command. Unsupported builds
start without the variable or a print pipe, keeping their ordinary stdout and
stderr log destinations. Their print WebSocket returns HTTP `404`.

Captured lines appear on launcher stdout as `node-1 casper_print: <text>`.
MCP-managed networks use stderr to preserve the stdio MCP transport.

Connect before submitting the transaction you want to observe:

```bash
wscat -c ws://127.0.0.1:11100/prints/node-1/
```

Each WebSocket text message contains one UTF-8 line, with the terminating
newline removed and no launcher prefix or JSON wrapper. Empty lines are
preserved; a final unterminated line is flushed when the pipe closes. A print
containing embedded newlines produces several messages. The current node patch
supplies no transaction hash, execution status, or call stack. Prints do not
replace the node's SSE transaction events or ordinary node logs.

The stream is live-only, with no replay. Multiple clients can subscribe to the
same node independently. Connect to each node separately when collecting the
whole network; validators can print the same transaction independently.
Subscribers attach to one child process invocation: EOF closes the socket,
including at upgrade boundaries. Reconnect to the same URL for its next
invocation. An unavailable node stream returns HTTP `404` before upgrading.

Each subscriber has a bounded queue of 256 lines. A client that falls behind
is disconnected with WebSocket code `1013` and an output-loss reason. Console
output is also bounded and can drop lines if its destination stalls. Neither
consumer blocks the pipe reader. Lines larger than 1 MiB stop forwarding for
that invocation and close subscribers with code `1011`; the launcher continues
draining the pipe. Network shutdown closes active WebSockets. There is no
cross-node ordering guarantee.

## Websocket Usage

Use websocket mode for interactive diagnostics so a single connection can send
commands and receive responses:

```bash
wscat -c ws://127.0.0.1:11100/diagnostics/node-1/
```

## HTTP Usage

HTTP POST mode is useful for automation or environments where keeping a
websocket open is inconvenient. The response is newline-delimited JSON.

Set a failure point:

```bash
curl -v -XPOST --data 'stop --at block:250' http://127.0.0.1:11100/diagnostics/node-1/
```

Dump network info:

```bash
curl -v -XPOST --data 'net-info' http://127.0.0.1:11100/diagnostics/node-1/
```

Dump queues:

```bash
curl -v -XPOST --data 'dump-queues' http://127.0.0.1:11100/diagnostics/node-1/
```

## Related CLI

Print a random diagnostics socket path for a running node:

```bash
casper-devnet network casper-dev port --diagnostics
```

For other endpoint selectors, see the [CLI reference](cli-reference.md).
