# CLI Reference

This reference is written from the generated `--help` output. Re-check command
names, flags, and defaults with `cargo run --quiet -- ... --help` when changing
CLI behavior.

## Top-Level Commands

```text
casper-devnet <COMMAND>
```

| Command | Purpose |
| --- | --- |
| `start` | Setup assets if needed and start the devnet. |
| `mcp` | Run the MCP control plane server. |
| `assets` | Manage downloaded and custom asset bundles. |
| `derive` | Derive deterministic account material from a BIP32 path or preseeded alias. |
| `network` | Inspect or mutate a managed network. |
| `networks` | List or remove managed network directories. |

## `casper-devnet start`

```text
casper-devnet start [OPTIONS]
```

Common examples:

```bash
casper-devnet start
casper-devnet start --asset 2.1.3
casper-devnet start --custom-asset dev
casper-devnet start --asset 2.1.3 --protocol-version 2.2.0
casper-devnet start --setup-only
casper-devnet start --force-setup
casper-devnet start --network-name beta --port-offset 1000
```

Options:

| Flag | Meaning |
| --- | --- |
| `--network-name <name>` | Network name used in paths and configs. Default: `casper-dev`. |
| `--net-path <path>` | Override the base path for network runtime assets. |
| `--port-offset <n>` | Add `n` to every node port and the shared proxy port. Range: `0`–`2900`. Defaults to the saved network offset, or `0` for a new network. |
| `--asset <version>` | Versioned asset from the assets store, for example `2.1.3`. |
| `--custom-asset <name>` | Custom asset from `assets/custom/<name>`. |
| `--protocol-version <version>` | Protocol version to write into the generated chainspec. |
| `--chainspec-override <KEY=VALUE>` | Patch a generated chainspec value using TOML value syntax. Repeatable. |
| `--node-count <n>` | Number of nodes to create and start. Aliases: `--nodes`, `--validators`. Default: `4`. |
| `--users <n>` | Number of user accounts to generate. Defaults to node count. |
| `--delay <seconds>` | Genesis activation delay. Default: `3`. |
| `--log-level <level>` | Child process log level passed as `RUST_LOG`. Default: `info`. |
| `--node-log-format <format>` | Node logging format written to config. Default: `json`. |
| `--snoop-jsonrpc` | Show JSON-RPC params, results, and routing details in the proxy's human-readable stderr logs. |
| `--setup-only` | Create generated assets and exit without starting processes. |
| `--force-setup` | Rebuild generated assets even when they already exist. |
| `--seed <string>` | Deterministic seed for devnet key generation. Default: `default`. |

`--asset` and `--custom-asset` are mutually exclusive. If neither is supplied,
`start` uses the newest versioned asset bundle.

`--chainspec-override` uses `key.path=<toml-value>` syntax and only applies to a
fresh setup. Use `--force-setup` when the network directory already exists.
Overrides are applied before launcher defaults, so `--protocol-version`,
`--delay`, `--network-name`, and `--node-count` still control their generated
chainspec fields.

Use distinct, non-overlapping offsets for concurrent `start` processes. Setup
stores the offset in the network directory, so a later `start` or `network ...
port` call reuses it. Changing an existing network's offset requires
`--force-setup` because its generated node and sidecar configs contain the old
ports.

Use `--setup-only` when you want to tweak generated chainspecs or node configs
before launching. `--setup-only` writes configs that reference
`keys/secret_key.pem`, but it does not create regular consensus secret key PEM
files. Managed `start` and MCP runs use one-shot inherited pipe key delivery at
runtime.

With the default offset, the canonical JSON-RPC endpoint is
`http://127.0.0.1:11100/rpc`. Proxy logs name each method by default and expand
error responses; `--snoop-jsonrpc` also shows params, results, and routing
details. See
[JSON-RPC proxy](json-rpc-proxy.md). Diagnostics and per-node contract-print
WebSockets share the same port; see [diagnostics and prints](diagnostics.md).

## `casper-devnet assets`

```text
casper-devnet assets <COMMAND>
```

| Command | Purpose |
| --- | --- |
| `add` | Extract a local `.tar.gz` bundle, or install a named custom asset. |
| `pull` | Download bundles from the upstream asset release. |
| `list` | List installed protocol versions and custom assets. |
| `path` | Print the absolute path to a named custom asset directory. |

Download assets:

```bash
casper-devnet assets pull
casper-devnet assets pull --force
casper-devnet assets pull --target x86_64-unknown-linux-gnu
```

`assets pull` flags:

| Flag | Meaning |
| --- | --- |
| `--target <triple>` | Target triple to select from release assets. Defaults to the build target. |
| `--force` | Re-download and replace existing assets. |

Install assets:

```bash
casper-devnet assets add /path/to/assets-bundle.tar.gz

casper-devnet assets add dev \
  --casper-node /path/to/casper-node \
  --casper-sidecar /path/to/casper-sidecar \
  --chainspec /path/to/chainspec.toml \
  --node-config /path/to/node-config.toml \
  --sidecar-config /path/to/sidecar-config.toml
```

`assets add` accepts local files only; URLs are not supported.

Custom asset names are write-once. Reusing an existing name returns an error
instead of replacing the asset directory. Custom assets install symlinks to the
provided files; network hooks remain network-scoped under `networks/<network>/`.

> [!TIP]
> Symlink-backed custom assets are useful for rapid source-build feedback loops.
> Point `--casper-node` and `--casper-sidecar` at binaries under a local
> `./target` directory, rebuild those binaries from source, then restart the
> network to pick up the newly built node and sidecar through the existing
> symlinks.

Supported release targets for `assets pull`:

- `aarch64-apple-darwin`
- `aarch64-unknown-linux-gnu`
- `x86_64-apple-darwin`
- `x86_64-unknown-linux-gnu`

Inspect assets:

```bash
casper-devnet assets list
casper-devnet assets path dev
```

## `casper-devnet networks`

```text
casper-devnet networks <COMMAND>
```

```bash
casper-devnet networks list
casper-devnet networks list --net-path /tmp/devnets
casper-devnet networks rm casper-dev
casper-devnet networks rm casper-dev --yes
```

| Command | Flags |
| --- | --- |
| `list` | `--net-path <path>` |
| `rm <network-name>` | `--net-path <path>`, `-y, --yes` |

## `casper-devnet network <network>`

```text
casper-devnet network <NETWORK_NAME> <COMMAND>
```

| Command | Purpose |
| --- | --- |
| `add-nodes` | Add managed nodes to a running network. |
| `is-ready` | Check whether a network has observed a block. |
| `path` | Print the network root or staged config paths. |
| `port` | Print the canonical RPC proxy or a random live node endpoint. |
| `status` | Print REST `/status` for a specific node. |
| `stage-protocol` | Stage a protocol upgrade. |

Examples:

```bash
casper-devnet network casper-dev is-ready
casper-devnet network casper-dev path
casper-devnet network casper-dev path 2.2.0
casper-devnet network casper-dev port --rpc
casper-devnet network casper-dev status --node-id 1
casper-devnet network casper-dev add-nodes --count 2
```

Endpoint flags for `port` are mutually exclusive:

```bash
casper-devnet network casper-dev port --rpc
casper-devnet network casper-dev port --sse
casper-devnet network casper-dev port --rest
casper-devnet network casper-dev port --binary
casper-devnet network casper-dev port --diagnostics
```

`port` prefers the live control socket when a network is actively managed by
`start` or MCP. If live discovery is unavailable, it falls back to `state.json`.
The `--rpc` selector is different: it prints the stable proxy endpoint at
`http://127.0.0.1:(11100 + port_offset)/rpc` (`11100` by default). The other
selectors choose a running node.

Stage a protocol upgrade:

```bash
casper-devnet network casper-dev stage-protocol \
  --asset 2.1.3 \
  --protocol-version 2.2.0 \
  --activation-point 123
```

`stage-protocol` requires exactly one asset selector: positional `[asset]`,
`--asset <version>`, or `--custom-asset <name>`. It also requires
`--protocol-version <version>` and `--activation-point <era-id>`.
`--chainspec-override <KEY=VALUE>` may be repeated.

See [Hooks and upgrades](hooks-and-upgrades.md) for live/offline staging behavior
and hook timing.

## `casper-devnet mcp`

```text
casper-devnet mcp [OPTIONS]
```

Options:

| Flag | Meaning |
| --- | --- |
| `--transport <stdio|http|both>` | MCP transport mode. Default: `both`. |
| `--http-bind <addr:port>` | HTTP bind address. Default: `127.0.0.1:32100`. |
| `--http-path <path>` | HTTP mount path. Default: `/mcp`. |
| `--net-path <path>` | Override network runtime root. |
| `--snoop-jsonrpc` | Show JSON-RPC params, results, and routing details in the proxy's human-readable stderr logs. |

See [MCP workflow](mcp.md) for client configuration and MCP tool usage, and
[JSON-RPC proxy](json-rpc-proxy.md) for proxy behavior and logs.

## `casper-devnet derive`

```text
casper-devnet derive [OPTIONS] <--account <ALIAS>|--path <PATH>> <--secret-key|--public-key|--account-hash|--eth-address> <NETWORK_NAME>
```

Examples:

```bash
casper-devnet derive casper-dev --account validator-1 --secret-key
casper-devnet derive casper-dev --account user-1 --secret-key --secret-key-format raw
casper-devnet derive casper-dev --account user-1 --secret-key --secret-key-format eth
casper-devnet derive casper-dev --account user-1 --eth-address
casper-devnet derive casper-dev --account user-1 --public-key
casper-devnet derive casper-dev --path "m/44'/506'/0'/0/100" --account-hash -o -
```

Options:

| Flag | Meaning |
| --- | --- |
| `<NETWORK_NAME>` | Managed network used for account derivation. Required. |
| `--account <alias>` | Preseeded `user-N` or `validator-N` alias from the network's `derived-accounts.csv`. |
| `--path <path>` | BIP32 derivation path, for example `m/44'/506'/0'/0/0`. |
| `--secret-key` | Print or write the derived secret key. |
| `--secret-key-format <raw\|eth\|pem>` | Secret key format. Default: `pem`; valid only with `--secret-key`. `raw` is the 32-byte secret scalar as lowercase hex; `eth` is the same scalar prefixed with `0x`. |
| `--public-key` | Print or write the derived public key hex. |
| `--account-hash` | Print or write the derived account hash. |
| `--eth-address` | Print or write the 20-byte Ethereum address as `0x`-prefixed lowercase hex. |
| `--seed <string>` | Deterministic seed for derivation. Default: `default`. |
| `--net-path <path>` | Override the base path for network runtime assets used for alias lookup. |
| `-o, --output <path>` | Output directory, or `-` to force stdout. |

Exactly one of `--account` or `--path` must be used, and the network name is
always required.
Exactly one of `--secret-key`, `--public-key`, `--account-hash`, or
`--eth-address` must be used.
Accounts are read from the selected network's `derived-accounts.csv`; the
derived account hash must match the CSV entry. `--path` bypasses account lookup.
When `-o/--output` names a directory, raw, Ethereum, and PEM secret keys are
written as `secret_key_hex`, `secret_key_eth`, and `secret_key.pem`,
respectively. Ethereum addresses are written as `eth_address`.

## Asset Bundle Layout

Versioned bundles are extracted under `assets/v{version}/` and must contain:

```text
vX.Y.Z/bin/casper-node
vX.Y.Z/bin/casper-sidecar
vX.Y.Z/chainspec.toml
vX.Y.Z/node-config.toml
vX.Y.Z/sidecar-config.toml
vX.Y.Z/manifest.json
```

Runtime state is stored at `networks/<network>/state.json` under the platform
data directory unless `--net-path` overrides the network runtime root.
