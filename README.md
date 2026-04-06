# clmm_amm_mev

Real-time MEV backrun detector for Raydium AMM v4 and CLMM on Solana, built in Rust.

Streams live transactions via Yellowstone gRPC, decodes swap instructions from both pool types, and flags cross-pool price divergence opportunities — all with sub-second latency.

---

## How it works

Raydium AMM (constant-product) and CLMM (concentrated liquidity) trade the same assets but price them differently. Every large swap causes a transient spread between the two pools — this tool detects that spread in real time and surfaces backrun opportunities.

Price is derived from pre/post token balance deltas on each transaction, so no CLMM account state decoding is required. Works identically for both pool types.

---
## Requirements

- Rust (edition 2021)
- A Yellowstone gRPC endpoint + token (e.g. from [Svs](https://www.solanavibestation.com/) [Triton](https://triton.one/), [Helius](https://helius.dev/) [shyft](https://shyft.to) [Solami](https://solami.fast) )

---

## Usage

```bash
cargo run -- --endpoint <grpc_endpoint> --x-token <token>
```

---

## Project structure

```
src/
  main.rs              # gRPC stream setup, subscription filters, entry point
  backrun/mod.rs       # CrossDexDetector — price tracking & spread detection
  processor/
    core.rs            # Transaction deserialization from Yellowstone updates
    decoder.rs         # Instruction decoding via IDL
    builder.rs         # Parsed transaction construction
    parser.rs          # IDL-based instruction parser
    types.rs           # DecodedInstruction and related types
    models/            # Mappers and serialization helpers
parsers/
  raydium_amm_interface/       # Auto-generated AMM instruction types
  raydium_clmm_swap_interface/ # Auto-generated CLMM instruction types
idls/
  raydium_amm.json
  raydium_clmm.json
  token_program_idl.json
```

---

## Parameters

| Parameter | Description |
|-----------|-------------|
| `MIN_SOL_LAMPORTS` | Minimum trade size to consider (default: 0.1 SOL) |
| `MIN_NET_SPREAD_BPS` | Minimum net profit threshold (default: 50 bps / 0.5%) |
| `ROUND_TRIP_FEE_BPS` | Estimated round-trip fee (default: 50 bps) |
| `GAS_LAMPORTS` | Estimated gas for two transactions (~0.005 SOL) |

---

## References

- Yellowstone gRPC Rust example: https://github.com/rpcpool/yellowstone-grpc/tree/master/examples/rust
- Raydium AMM program: `675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8`
- Raydium CLMM program: `CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK`