# JSON-RPC Reverse Proxy

Every network launched by `casper-devnet start` or managed by
`casper-devnet mcp` has one canonical application-facing JSON-RPC endpoint. By
default it is:

```text
http://127.0.0.1:11100/rpc
```

By default the service binds to `0.0.0.0:11100`, which also makes it usable
through a Docker port mapping. The same listener also serves
[diagnostics and contract-print WebSockets](diagnostics.md).
`casper-devnet network <network> port --rpc`
prints this stable URL. Startup details show it once rather than advertising
each node's sidecar as a primary RPC endpoint.

For concurrent networks, pass `--port-offset` to CLI `start` or `port_offset`
to MCP `spawn_network` for each additional network. The offset shifts both the
proxy and its per-node sidecars; for example, offset `1000` uses proxy port
`12100` and node-1 port `12101`.
The launcher saves the offset in the network directory. It reserves the
listener before destructive setup begins. If another process already owns the
selected proxy port, startup fails without rebuilding the network. The proxy
is mandatory for a running network and shuts down with it; if the proxy server
exits unexpectedly, the launcher stops the managed network.

## Request Routing

For each incoming HTTP request, the proxy reads the shared process state,
deduplicates sidecars with live PIDs, and randomly selects one. Nodes added
while the network is running and restarted sidecars automatically enter the
candidate set.

The complete request, including a JSON-RPC batch or malformed JSON, is one
routing unit and goes to one sidecar. The proxy:

- preserves the HTTP method, query string, body bytes, and end-to-end headers;
  transport framing and authority headers are regenerated for each hop
- preserves the upstream HTTP status, body bytes, and end-to-end response
  headers
- removes hop-by-hop headers
- adds no application-level body limit or timeout
- makes exactly one upstream attempt, so a transaction is never submitted
  again automatically

If no running sidecar is available, the proxy returns HTTP `503 Service
Unavailable`. If the selected upstream cannot be reached or forwarding fails,
it returns HTTP `502 Bad Gateway`; it does not try another sidecar. Responses
received from the selected sidecar, including error statuses and JSON-RPC error
objects, pass through unchanged.

Per-node sidecars remain available at their internal endpoints. The RPC port
formula is:

```text
11000 + 100 + node_id + port_offset
```

For example, node 1 listens at `http://127.0.0.1:11101/rpc`. Port `11100` is the
canonical proxy's reserved slot. MCP tools that take `node_id` deliberately use
the corresponding per-node endpoint, bypass the proxy, and are not snooped.

## Human-Readable RPC Logs

The proxy writes Foundry-style, human-readable logs to stderr. Without any
extra flag, each request prints only its JSON-RPC method:

```text
[JSON-RPC] info_get_status
```

A batch prints one method line for every call. Successful response payloads are
quiet by default. An HTTP error, JSON-RPC `error` object, malformed non-empty
response, or proxy forwarding failure prints an error block automatically:

```text
[JSON-RPC] chain_get_block
[JSON-RPC ERROR] chain_get_block
  error: {
      "code": -32001,
      "message": "block not found",
      "data": {
        "height": 99
      }
    }
```

The complete JSON-RPC error object is shown, including `data`. For an erroneous
HTTP or malformed upstream response, the block includes its HTTP status and
response body. Proxy-generated `502` and `503` failures include their error
message.

Pass `--snoop-jsonrpc` to either execution mode for correlated input/output
details:

```bash
casper-devnet start --snoop-jsonrpc
casper-devnet mcp --snoop-jsonrpc
```

Verbose request blocks include a timestamp, correlated proxy request ID,
direction, selected node and upstream, request size, JSON-RPC ID, and
pretty-printed `params`. Verbose response blocks include the same correlation
data plus HTTP status, latency, response size, and the pretty-printed `result`
or `error`. Batch responses are matched back to method names by JSON-RPC ID.
Malformed bodies are shown as text, or lossless `0x` hexadecimal when they are
not valid UTF-8.

Params, results, errors, and malformed bodies are neither truncated nor
redacted. Use verbose snooping only for local development data that is safe to
write to the terminal or its capture logs. Logging does not change the bytes
sent upstream or returned to the client. Keeping all proxy output on stderr
also prevents MCP stdio output from being corrupted.

## Docker

Publish port `11100` from the container:

```bash
docker run --rm -it \
  -p 11100:11100 \
  ghcr.io/veles-labs/casper-devnet
```

Clients on the host then use `http://127.0.0.1:11100/rpc`. Publishing the
node-1 sidecar port `11101` is not required for normal application traffic.
