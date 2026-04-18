# avax-consensus

A small Rust simulation of a Snow-style transaction consensus(from Avalanche Network) flow across a local in-memory network.

## What it does
- Starts a network of 10 nodes.
- Injects one random transaction every 500ms.
- Each node validates, samples peers, exchanges query responses, and prints a final decision.

## Run
```bash
cargo run
```

## Console output
- `[BOOT]` network startup details.
- `[TX]` transaction injection (node, short hash, data, nonce).
- `[VALIDATION]` local validation result and reason if invalid.
- `[DECISION]` final node decision with vote counts.
- `[REVALIDATE]` appears when a node disagrees with peer-provided status and recomputes locally.


## Notes
- This is a simulator, not a production consensus implementation.
- Network, storage, and cryptographic validation are intentionally simplified for learning and experimentation.
