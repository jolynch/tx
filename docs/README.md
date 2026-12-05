# Documentation

The docs are organized into five top-level sections:

- [Architecture](./arch/OVERVIEW.md): system design, data flow, performance model, and integrity verification
- [Public Interface](./pub/CLI.md): CLI usage, flags, and operator-facing workflows
- [FTCP Protocol](./ftcp/OVERVIEW.md): wire protocol, manifest format, and frame format
- [Benchmarking](./bench/OVERVIEW.md): `tx-bench` two-host benchmark harness (spec)
- [Development](./dev/CODE.md): code map, package internals, and testing practice

## Architecture

- [Overview](./arch/OVERVIEW.md)
- [Cloud transfer limits](./arch/CLOUD.md)
- [Transfer Modes](./arch/TRANSFER.md)
- [Verification](./arch/VERIFICATION.md)
- [Fault Injection](./arch/FAULTS.md)

## Public Interface

- [CLI Reference](./pub/CLI.md)

## FTCP

- [Overview](./ftcp/OVERVIEW.md)
- [FTCP authentication specification](./ftcp/AUTH.md)
- [Manifest Format (FM/1)](./ftcp/MANIFEST.md)
- [Frame Format (FX/1)](./ftcp/FRAMING.md)

## Benchmarking

- [Overview](./bench/OVERVIEW.md)
- [CLI](./bench/CLI.md)
- [Dataset](./bench/DATASET.md)
- [Trace](./bench/TRACE.md)

## Development

- [Code map](./dev/CODE.md)
- [Testing](./dev/TESTING.md)

## Ideas

- [Future work](./IDEAS.md)
