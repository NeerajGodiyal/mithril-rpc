# Mithril Native Yellowstone gRPC & In-Process Update Feed

## Goal

Build a production-grade, native **Yellowstone gRPC (Geyser)** streaming interface and zero-copy in-process Go module API directly inside Mithril — enabling drop-in compatibility with existing Yellowstone clients (`yellowstone-grpc-client`, Richat, `yellowstone-thorofare`, `grpc-monitor`, indexers, trading bots) without C-ABI `.so` plugins and at **~15 GiB Mainnet RAM** (vs `256–512 GiB` for a full validator with a C-ABI Geyser plugin), while keeping idle replay overhead near zero (`<= 2%` gate) and minimizing active-stream replay overhead.

---

## Architecture & Capabilities

### 1. Yellowstone gRPC Protocol & Feature Parity
- **Subscriptions:** `accounts`, `slots`, `transactions`, `transactions_status`, `blocks` (`SubscribeUpdateBlock`), `blocks_meta`, and `entry` (PoH entries).
- **Filtering & Bandwidth Controls:** `account`, `owner`, `memcmp` (`bytes`/`base58`/`base64`) with O(1) secondary `(Owner, Offset, Prefix8/4)` & `(Owner, DataSize)` indexes, `datasize`, `lamports` (`eq`/`ne`/`lt`/`gt`), `token_account_state`, `nonempty_txn_signature`, `accounts_data_slice`, transaction `account_include`/`account_required`/`account_exclude`/`signature`/`vote` (strict Yellowstone spec: `vote == nil` matches both vote & non-vote, `vote == true` vote-only, `vote == false` non-vote-only)/`failed`, and `blocks` `account_include` (matching both `Pubkey` and `Owner`) + `include_transactions`/`include_accounts`/`include_entries` + accurate total `UpdatedAccountCount`.
- **Full Transaction Metadata:** Log messages, inner instructions (CPI), pre/post SPL Token & Token-2022 balances, ALT loaded addresses, return data, compute units, **`TransactionStatusMeta.cost_units` (field 17, matching Solana simple-vote & exact write-lock/sig/data/loaded-data protocol cost)**, fees, and exact Solana bincode `TransactionError`.
- **Intra-Slot & Slot Lifecycle:** `FirstShredReceived`, `CreatedBank`, early `Completed` (at shred assembly, O(1) disconnect via per-subscriber `completedSlots`), `Processed`, cryptographically verified `(slot, blockhash)` delegated `Confirmed`, `Finalized` (with `ImpliedConfirmed` ordering when skipping intermediate states, including direct `MarkDurable`), and `Dead` — with strict wire ordering (`COMPLETED -> PROCESSED -> CONFIRMED -> FINALIZED`).
- **Durable Reconnect, Parallel History Resume & Lossless Shutdown:** In-memory resume ring with async columnar `MFA4`/`MFA5` + chunked `MFT2` S2 cold compaction + bounded 4-worker parallel ordered persisted history backfill via `from_slot` (parent-chain bridge handling skipped Solana slots cleanly) and `SubscribeReplayInfo`, surviving cold `SIGTERM` restarts. Scoped `x-client-id` metadata preserves a 2-minute `ResumeGrace` lease across brief disconnects (with per-tenant cap + O(log G) trial-eviction safety). `Hub.CloseGraceful` + `Server.StopGraceful` drain tail captures, in-process modules, and HTTP/2 streams cleanly on both bounded completion and clean `SIGINT`/`SIGTERM`.
- **Unary RPCs, Protocol Parity & Compression:** `Ping`, `GetLatestBlockhash` (zero-alloc `8×9`-limb Base58 encode), `GetBlockHeight`, `GetSlot`, `IsBlockhashValid`, cached `GetVersion` (reporting Mithril version & feed capabilities), `SubscribeReplayInfo`, **initial ping-only `SubscribeRequest` parity** (bounded by 30s timeout and 64 pre-subscribe pings for dynamic stream setup); tuned one-shot pure-Go `klauspost/compress/zstd` (32 KiB window, no-entropy mode, 17-byte header pre-flight + bounded 4 MiB one-shot decode + single-pass 8 MiB-window low-mem streaming with zero double-decompression) and standard `gzip` gRPC compression.
- **Operations & Security:** Unconditional unary/stream/recv-goroutine panic recovery, `netutil.LimitListener` pre-auth TCP/UDS connection cap (`feed.max_connections`, default auto `max(128, max_subscribers*4)`), `ConnectionTimeout(10s)`, `MaxConnectionIdle(5m)` (0-stream idle only; active Yellowstone streams never timed out), fail-closed auth on non-loopback listeners (constant-time SHA-256 token matching), zero-downtime `token_file` (`0600`/`O_NOFOLLOW`, `64 KiB` cap) + TLS `GetCertificate` (`0600` key/`O_NOFOLLOW`, `1 MiB` cap, content-digest check with no `os.Stat` fast-path) hot-reload via both `SIGHUP` and 5s watcher, atomic `0600` UDS bind via private `0700` staging directory, native TLS 1.2+, 15s server-initiated `SubscribeUpdatePing` heartbeats, 100ms anti-DoS dynamic filter coalescing (`FilterApplyInterval` preserving coalesced pings), standard `grpc.health.v1.Health`, and **19 `mithril_feed_*` Prometheus metrics** exported on `/metrics`.

### 2. Performance Engineering Highlights
- **Replay Hot-Path, FRODO Integration & RSS Reduction:**
  - Zero-copy COW account capture via `Arena.ContainsSlice` O(1) bounds check + deferred arena detachment + pooled `feedLastKeyTable`; 8-shard generic `feedSlab[T]` (`byte`, `AccountEvent`, `uint64`, `InnerInstruction`, `InnerInstructionGroup`, `TokenBalance`) + `[8]sealevel.LogSlab`.
  - Zero-stack-escape `feedPreTokenScratch` pool (gated on `txHasTokenProgram`), pointer-free `matchedBuf [32]int` in `recordSuccessCommit` (eliminating 3.3 KiB stack zeroing per tx), single-pass `flattenSealLocked` (fused flatten + write-version stamp + byte sum), and `CalculateBankHash`-overlapped `preSealOwned`.
  - FRODO `workAhead.run` + `workAhead.race` wired with `setFullMeta`, `setLogSlab`, `setWantPreBalances`, `setPreBalancesBuf` (`u64Slabs`), and atomic `matchState` caching; `ResolveLookupsWith` ALT unpinning; protocol-exact zero-alloc `isSimpleVoteTransaction`; 8-shard `chargeBytesSharded`.
  - Async pointer-free columnar `MFA4`/`MFA5` (2B owner dictionary, zero S2 on random pubkeys/sigs, 256 KiB S2 `Data` chunks) and chunked `MFT2` (256 KiB S2 tx chunks) cold compaction — cutting `richat_full_stream` RSS by **`-1,795 MiB`** vs the uncompressed ring (`8059 -> 6264 MiB`, **`-518 MiB`** vs single-blob S2).
- **Zero-Copy Wire Encoding, Zstd & Lock-Free 256-Sub Fanout:**
  - Unrolled upper-triangular 8×9-limb pure-Go fixed 32-byte Base58 encoder (`41.1 ns/op` Linux / `37.5 ns/op` M2, `0 allocs`) **and 9-char-chunk zero-alloc `decodeBase58_32` (`39.2 ns/op` Linux / `33.9 ns/op` M2, `0 allocs`)** with pre-allocation length/limit guards.
  - Pre-encoded WSOL/USDC/USDT/SPL-Token/Token-2022 wire constants + single-grow `appendPackedUint64` / `AccountKeys` / `Loaded` / `LogMessages`.
  - One-shot pooled `klauspost/compress/zstd` (`SpeedFastest`, no-entropy, 32 KiB window — **21% faster than CGO `libzstd`** on Linux benchmarks, verified against stock Rust `yellowstone-grpc-client` release `v17.0.3` / crate `12.2.0`), lock-free atomic dense `bankWireCache` + shared `PreparedMsg` cache (`blockWires` + tx/account/meta sharing), and direct-handoff `Subscription.enqueue`.
  - **8-sharded parallel Swiss-tag `pubkeySet` & `UnionFilter` (`compileUnionFromCompiled`, zero-copy single-sub sharing)**, **8-sharded parallel Swiss-tag `pubkeyMaskTable` `hubRouter`** (`60.2 µs/bank` M2 / `70.9 µs` Linux, `8 allocs`), **batch-coalesced dispatcher** (`subReqCh`/`updateReqCh`/`unsubReqCh` with priority `drainUnsubscribes` + clean rollback on `MaxUnionKeys`), slashing `100k`-key compile to **`3.24 ms` Linux / `1.64 ms` M2 (`3.0×` vs single-shard)** and `32 × 10k` concurrent TCP subscribes **`20.6×` (`814.6 ms → 39.5 ms`)**.
- **Live Turbine Ingress & Live-Tip Latency:**
  - Linux `recvmmsg(2)` 64-datagram `ReadBatch` UDP ingress, zero-alloc stack `sha256.Sum256` Merkle proofs (`1,133 ns/op, 0 allocs` Linux / `937 ns/op` M2), lock-free L1 `[4096]atomic.Pointer` shred `sigcache` with generation epochs.
  - Inline `[68]*Shred` `fecState` arrays (`226 ns/op, 3 allocs`), 2-level paged `shredStore` (256-ptr pages: `18.7 µs` / `4.0×` less memory), flat pointer-free `repairScanScratch` + page-wise scan (`133 -> 13 allocs` at 1k shreds, `1,927 -> 13 allocs` at 20k shreds), O(1) `slotState.complete()` & `outstandingBySlot`, pooled `entryBatchIndex`, and parallel single-slot live-tip `entryPrefetchPool`.

---

## Verified Benchmarks

### 1A. Offline Replay Overhead Progression (Linux 16-Core, FRODO-On `4096 MB`, 16-Run ABBA)

Hardware & corpus: AMD Ryzen 7 PRO 8700GE (16-core Linux), 136 Mainnet banks (`472666114..472666249`, timed window `472666178..472666241`, `timed_corpus_sha256: 8ed4c5b5e8b359b36227761786d022736412dc2a67922b888fb19ae22b5c4e7d`, `avg_cu_per_block = 17,033,871.2`), isolated `systemd-run` (`AllowedCPUs=0-5`, `MemoryMax=30G`, `GOMAXPROCS=6`, `program_cache_max_mb = 4096`, `speculation = "on"`, `[rpc] port = 0`).

| Arm (`n=2` ABBA) | Initial Feed | + FRODO Full-Meta | + Zero-Copy COW | + Cold S2 Compaction | **+ Columnar MFA4/MFT2 & Slabs (Current)** | Total Improvement |
|---|---:|---:|---:|---:|---:|---:|
| `off` (feed disabled baseline) | `1593.7 ms` | `1592.2 ms` | `1642.9 ms` *(warm `1595.8`)* | `1601.5 ms` | **`1592.1 ms`** (`+0.00%`) | — |
| `on_0sub` (enabled, 0 subs; gate `<= +2%`) | `+0.55%` | `-0.17%` | `-3.16%` (`1591.0 ms`) | `-0.21%` (`1598.1 ms`) | **`-0.33%` (`1586.9 ms`, PASS)** | **`~0%` idle overhead** |
| `slots_meta` (slots + block_meta) | `+0.20%` | `-0.01%` | `-3.02%` (`1593.2 ms`) | `-0.62%` (`1591.6 ms`) | **`+0.47%` (`1599.6 ms`)** | **`~0%` overhead** |
| `busy_owner` (SPL Token + Oracle owner) | `+2.46%` | `+1.28%` | `-1.95%` (`1610.9 ms`) | `+1.41%` (`1624.0 ms`) | **`+1.14%` (`1610.2 ms`)** | **`-13.8 ms` vs single-blob S2 (`5590 MiB` RSS)** |
| `tx_v1_lean` (all non-vote txs, lean meta) | `+6.15%` | `+4.28%` | `+0.93%` (`1658.1 ms`) | `+4.22%` (`1669.1 ms`) | **`+4.17%` (`1658.4 ms`)** | **`-10.7 ms` & `-83 MiB` vs single-blob S2** |
| **`tx_fullmeta`** (full logs+CPI+tok+cost+ret) | `+62.60%` (`2591 ms`) | `+10.54%` (`1760 ms`) | `+10.73%` (`1819 ms`) | `+9.09%` (`1747.0 ms`) | **`+10.25%` (`1755.3 ms`)** | **`-836 ms` (`6.1×` less overhead)** |
| **`fullmeta_vs_lean`** (full-meta marginal cost vs lean) | `+53.18%` | `+6.01%` | `+9.71%` | `+4.67%` | **`+5.84%`** | **`9.1×` less overhead** |
| `busy_fanout_slow` (fast + slow eviction) | `+59.43%` | `+10.60%` | `+7.86%` (`1772 ms`) | `+9.87%` (`1759.6 ms`) | **`+10.63%` (`1761.3 ms`)** | **`-780 ms`, isolated** |
| **`richat_full_stream`** (ALL accts+txs+entries+meta) | `+82.17%` (`2904 ms`) | `+28.66%` (`2049 ms`) | `+23.30%` (`2025.6 ms`, `8059 MiB`) | `+26.71%` (`2029.3 ms`, `6781.6 MiB`) | **`+25.75%` (`2002.1 ms`, `6263.7 MiB`)** | **`-902 ms`, `-1,795 MiB` RSS (`-518 MiB` vs single-blob S2)** |

### 1B. Full Per-Arm Replay Detail (16-Run FRODO-On `4096 MB` ABBA, 6-Core Stress)

| Arm (`n=2` ABBA) | Span Values (ms) | Median Span (ms) | Delta vs `off` | `SlotReplay` Mean / p99 / Peak (ms) | `TxLoop` Mean / p99 (ms) | `CU/ns` | Med CPU / Max RSS |
|---|---|---:|---:|---|---|---:|---|
| `off` | `1586.618, 1597.506` | `1592.1` | `+0.00%` | `24.44 / 49.69 / 50.08` | `20.32 / 44.05` | `0.8382` | `28.67s / 5642.1 MiB` |
| `on_0sub` | `1597.089, 1576.643` | `1586.9` | `-0.33%` | `24.36 / 49.37 / 49.42` | `20.23 / 44.01` | `0.8418` | `28.68s / 5588.4 MiB` |
| `slots_meta` | `1611.625, 1587.617` | `1599.6` | `+0.47%` | `24.55 / 50.43 / 50.47` | `20.41 / 45.02` | `0.8348` | `28.93s / 5598.4 MiB` |
| `busy_owner` | `1613.205, 1607.119` | `1610.2` | `+1.14%` | `24.70 / 51.33 / 53.17` | `20.45 / 45.32` | `0.8331` | `28.96s / 5590.3 MiB` |
| `tx_v1_lean` | `1654.396, 1662.490` | `1658.4` | `+4.17%` | `25.43 / 51.12 / 51.64` | `21.04 / 45.09` | `0.8095` | `29.81s / 5662.4 MiB` |
| `tx_fullmeta` | `1758.170, 1752.333` | `1755.3` | `+10.25%` | `26.95 / 53.72 / 54.97` | `22.64 / 47.33` | `0.7523` | `31.53s / 5930.4 MiB` |
| `busy_fanout_slow` | `1775.003, 1747.683` | `1761.3` | `+10.63%` | `27.04 / 53.65 / 54.42` | `22.64 / 47.70` | `0.7523` | `31.87s / 6017.6 MiB` |
| `richat_full_stream` | `2010.590, 1993.573` | `2002.1` | `+25.75%` | `30.77 / 54.95 / 56.04` | `25.03 / 48.04` | `0.6805` | `35.52s / 6263.7 MiB` |

### 1C. 16-Core Production-Headroom Mainnet ABBA (`AllowedCPUs=0-15, GOMAXPROCS=16`)

Same 136-bank Mainnet corpus (`8ed4c5b5`, FRODO `4096 MB`, `speculation = "on"`, read-only `overlayfs` inside `systemd-run`), comparing 6-core constrained stress (`AllowedCPUs=0-5, GOMAXPROCS=6`) against full 16-core production headroom (`AllowedCPUs=0-15, GOMAXPROCS=16`, `n=2` ABBA, 12 runs):

| Mainnet 136-Bank Arm (`n=2` ABBA) | 6-Core Stress (`GOMAXPROCS=6`) | **16-Core Production (`GOMAXPROCS=16`)** | 16-Core Span Values (ms) | `SlotReplay` Mean / p99 (ms) | Max RSS / Med CPU |
|---|---:|---:|---|---|---|
| `off` (feed disabled baseline) | `1592.1 ms` (`+0.00%`) | **`1648.6 ms` (`+0.00%`)** | `1652.79, 1644.48` | `25.31 / 50.6` | `5614.1 MiB / 34.14s` |
| `on_0sub` (enabled, 0 subs) | `-0.33%` | **`+0.56%` (`1657.9 ms`)** | `1655.18, 1660.52` | `25.46 / 50.8` | `5518.5 MiB / 34.32s` |
| **`busy_owner`** (`Tokenkeg` + tx acct + `165B` slice) | `+1.14%` | **`+0.32%` (`1653.8 ms`)** | `1661.31, 1646.38` | `25.36 / 51.0` | `5561.5 MiB / 34.66s` |
| **`tx_v1_lean`** (all non-vote txs, lean meta) | `+4.17%` | **`+2.12%` (`1683.7 ms`)** | `1687.75, 1679.58` | `25.82 / 51.6` | `5578.3 MiB / 35.87s` |
| **`tx_fullmeta`** (all non-vote txs + full meta) | `+10.25%` | **`+6.56%` (`1756.7 ms`)** | `1756.65, 1756.81` | `26.96 / 53.7` | `6080.5 MiB / 38.70s` |
| **`richat_full_stream`** (ALL accts+txs+entries+meta) | `+25.75%` (`2002.1 ms`) | **`+19.11%` (`1963.6 ms`)** | `1954.82, 1972.42` | `30.15 / 55.6` | `6217.5 MiB / 46.39s` |

> At full 16-core production headroom, live `busy_owner` streaming adds **`+0.32%`** (noise floor), `tx_v1_lean` drops to **`+2.12%`**, `tx_fullmeta` drops to **`+6.56%`** (`26.96 ms/bank` = `14.8×` faster than the 400 ms Mainnet slot budget), and full `richat_full_stream` runs at **`30.15 ms/bank`** (`13.3×` headroom vs 400 ms slot time).
>
> **Yellowstone `vote == nil` full-stream verification (same 16-core host & 136-bank Alpenglow Mainnet corpus, `n=2` ABBA):** Because Alpenglow Mainnet uses off-chain Votor BLS certificates, all `62,236` transactions across the 136 banks are non-vote (`vote_txs=0`). Re-measuring with empty-filter `vote == nil` including both vote and non-vote transactions confirmed `100%` tx delivery (`62,236 / 62,236`) with `off = 1614.0 ms`, `richat_nonvote ({vote: false}) = 1987.9 ms (+23.17%, 30.90 ms/bank)`, and `richat_alltx ({vote: nil}) = 1994.5 ms (+23.58%, 31.04 ms/bank)` — identical within noise on Alpenglow Mainnet.

---

### 1D. Direct Head-to-Head: Reference Yellowstone Geyser Plugin (`libyellowstone_grpc_geyser.so`) vs Mithril Native Feed

Measured back-to-back on the exact same quiet 16-core Linux host (`AMD Ryzen 7 PRO 8700GE`, 16 Tokio worker threads on the reference plugin, real TCP loopback gRPC, `16 MiB` Mithril / `64 MiB` reference plugin max recv message size):

| Direct Head-to-Head Metric (Real TCP gRPC) | Reference Geyser Plugin | Mithril (Pre-Sharding) | **Mithril (Current)** | Current vs Reference |
|---|---:|---:|---:|---:|
| Idle `VmRSS` | `470.4 MiB` | `31.8 MiB` | **`32.0 MiB`** | **`14.7×` smaller** |
| Post-load `VmRSS` (after full suite) | `623.3 MiB` | `292.5 MiB` | **`241.6 MiB`** | **`2.58×` smaller** |
| `1,000`-key `SubscribeRequest` + Pong (p50) | `0.569 ms` | `0.388 ms` | **`0.366 ms`** | **`1.55×` faster** |
| `10,000`-key `SubscribeRequest` + Pong (p50) | `2.559 ms` | `1.954 ms` | **`1.581 ms`** | **`1.62×` faster** |
| `50,000`-key `SubscribeRequest` + Pong (p50) | `9.969 ms` | `11.98 ms` | **`6.865 ms`** | **`1.45×` faster** |
| **`100,000`-key `SubscribeRequest` + Pong (p50)** | `19.097 ms` | `20.81 ms` | **`12.212 ms`** | **`1.56×` faster** |
| Dynamic update `10k` (after ping-only open) | `2.003 ms` | rejected | **`1.613 ms`** | **`1.24×` faster** |
| Dynamic update `50k` (after ping-only open) | `8.967 ms` | rejected | **`7.313 ms`** | **`1.23×` faster** |
| Dynamic update `100k` (after ping-only open) | `20.599 ms` | rejected | **`16.033 ms`** | **`1.28×` faster** |
| `1 × 10k` concurrent stream wall | `2.743 ms` | — | **`1.766 ms`** | **`1.55×` faster** |
| `8 × 10k` concurrent streams wall | `5.832 ms` | `43.98 ms` | **`12.528 ms`** | **`2.15×` slower (`3.51×` faster vs pre-sharding)** *(builds global union+router)* |
| **`32 × 10k` concurrent streams wall (`320k` keys)** | `15.895 ms` | `814.58 ms` | **`39.490 ms`** | **`2.48×` slower (`20.6×` faster vs pre-sharding)** *(builds 320k union+router)* |
| Unary RPC p50 (`2,000` warm calls: Ping/Slot/BH/Ver) | `40.2–46.0 µs` | `49.7–50.6 µs` | **`49.4–51.1 µs`** | within `~9 µs` (`grpc-go` vs `tonic`) |
| Unary 8-worker `Ping` throughput | `77,071 RPS` | `75,011 RPS` | **`75,360 RPS`** | within `2.2%` |

> Why `8×10k` / `32×10k` builds take `12.5 / 39.5 ms` on Mithril vs `5.8 / 15.9 ms` on the reference plugin: the reference plugin does not build a global replay-side `UnionFilter` or inverted `hubRouter` (it forwards all writes from validator to Geyser and linearly scans subscribers). Mithril compiles both an immutable 8-sharded 320k-key `UnionFilter` (18 ns/acct replay pre-filter) and an 8-sharded `hubRouter` (O(1) per-event fanout) once on subscribe, eliminating per-slot replay drag across all subsequent banks.

---

### 1E. Cross-Language Stock Rust Client Benchmark (`yellowstone-grpc-client 12.2.0`)

Measured with an unmodified stock Rust client (`yellowstone-grpc-client 12.2.0`, `yellowstone-grpc-proto 12.3.0`, `tonic 0.14.6`, `zstd 0.13.3` / C `libzstd 1.5.7`, `tokio 1.53.1`) over real TCP loopback against Mithril (`493 B` average decoded `SubscribeUpdate` payload, 512 B account writes + v0 transactions with log messages; initial ping-only parity verified on every stream):

| Stock Rust Client Mode (Real TCP Loopback) | Clients | Decoded Events | Wall (ms) | **Aggregate `msgs/s`** | **Decoded `MiB/s`** | Latency `p50 / p95 / p99` |
|---|---:|---:|---:|---:|---:|---|
| **`1_tcp_raw`** | 1 | `32,000` | `34.70 ms` | **`924,428 msgs/s`** | **`434.8 MiB/s`** | — |
| **`1_tcp_zstd`** (bidirectional C `libzstd`) | 1 | `32,000` | `49.76 ms` | **`644,598 msgs/s`** | **`303.2 MiB/s`** | — |
| **`8_tcp_raw`** | 8 | `256,000` | `67.95 ms` | **`3,776,475 msgs/s`** | **`1,776.3 MiB/s` (`1.73 GiB/s`)** | — |
| **`8_tcp_zstd`** (shared `PreparedMsg` zstd) | 8 | `256,000` | `90.73 ms` | **`2,828,430 msgs/s`** | **`1,327.7 MiB/s` (`1.30 GiB/s`)** | — |
| `latency_tcp_raw` (`4,000` paced samples) | 1 | `4,000` | — | — | — | **`158.4 / 195.4 / 218.1 µs`** |
| `latency_tcp_zstd` (`4,000` paced samples) | 1 | `4,000` | — | — | — | **`118.5 / 219.0 / 248.2 µs`** |

---

### 2A. Transport Delivery Latency — All 5 Modes (Quiet Hosts, `2,000` Measured Events/Mode)

Measured from bank publication (`PublishBank`) to Go client decoded receipt (`verified_ok: true`):

| Transport Mode | Linux 16-Core p50 / p95 / p99 / max (ms) | Linux Acct / Tx p50 (ms) | Apple M2 p50 / p95 / p99 / max (ms) | Apple M2 Acct / Tx p50 (ms) |
|---|---|---|---|---|
| `in_process_module` | **`0.009 / 0.035 / 0.068 / 0.174`** | `0.009 / 0.009` | **`0.002 / 0.008 / 0.020 / 0.076`** | `0.002 / 0.002` |
| `uds_raw` | **`0.044 / 0.187 / 0.224 / 0.439`** | `0.034 / 0.044` | **`0.018 / 0.026 / 0.043 / 0.143`** | `0.014 / 0.018` |
| `uds_zstd` | **`0.081 / 0.231 / 0.278 / 0.837`** | `0.066 / 0.081` | **`0.024 / 0.037 / 0.068 / 0.220`** | `0.019 / 0.024` |
| `tcp_loopback_raw` | **`0.050 / 0.094 / 0.135 / 0.387`** | `0.041 / 0.050` | **`0.051 / 0.066 / 0.085 / 0.310`** | `0.046 / 0.051` |
| `tcp_loopback_zstd` | **`0.064 / 0.233 / 0.280 / 0.804`** | `0.054 / 0.064` | **`0.061 / 0.075 / 0.095 / 0.431`** | `0.056 / 0.061` |

### 2B. Multi-Subscriber Fanout Throughput — All 6 Go Client Modes (40 Full Blocks / `32,000` Events/Sub, Quiet Hosts)

#### Linux 16-Core (`AMD Ryzen 7 PRO 8700GE`, `go1.27.3`)

| Mode | Clients | Baseline Fanout | + One-Shot Zstd & Router | **Current (`msgs/s`)** | **Current (`MiB/s`)** | **Current (`blocks/s`)** | Gain vs Baseline / Prior |
|---|---:|---:|---:|---:|---:|---:|---:|
| `1_in_process_module` | 1 | `15.33M` | `14.47M` | **`11.60M msgs/s`** *(peak `12.40M`)* | **`5,781.5 MiB/s`** | `14,468.6` | `p50 = 9 µs` |
| `1_uds_raw` | 1 | `313.5k` | `323.6k` | **`327.4k msgs/s`** *(Rust TCP: **`924.4k`**)* | **`280.4 MiB/s`** | `407.7` | `+4.4%` vs baseline |
| **`1_uds_zstd`** | 1 | `90.0k` | `218.7k` | **`280.7k msgs/s`** *(Rust TCP: **`644.6k`**)* | **`240.6 MiB/s`** | **`349.5`** | **`3.12×` vs baseline (`+28.3%` vs prior)** |
| `8_uds_raw` | 8 | `1.36M` | `1.39M` | **`1.422M msgs/s`** *(Rust TCP: **`3.776M`**)* | **`1,219.0 MiB/s`** | `221.3` | `+4.6%` vs baseline |
| **`8_uds_zstd`** | 8 | `435.5k` | `1.018M` | **`1.157M–1.178M msgs/s`** *(Rust TCP: **`2.828M`**)* | **`992–1,010 MiB/s`** | **`180.1–183.4`** | **`2.71×` vs baseline (`+15.7%` vs prior)** |
| **`32_uds_raw`** | 32 | `1.39M` | `1.546M` | **`1.669M–1.702M msgs/s`** (`52.1k–53.2k/sub`) | **`1,430–1,459 MiB/s`** | **`64.9–66.2`** | **`+22.4%` vs baseline (`+10.1%` vs prior)** |

#### Apple M2 (8-Core `darwin/arm64`, `go1.27.3`)

| Mode | Clients | Baseline (`msgs/s`) | + One-Shot Zstd & Router | **Current (`msgs/s` / `MiB/s`)** | **Current (`blocks/s`)** | Gain vs Baseline / Prior |
|---|---:|---:|---:|---:|---:|---:|
| `1_in_process_module` | 1 | `22.60M` | `24.37M` | **`16.53M` / `8,236.1 MiB/s` (`8.04 GiB/s`)** | `20,611.5` | `p50 = 2 µs` |
| `1_uds_raw` | 1 | `353.6k` | `339.9k` | **`344.3k` / `295.2 MiB/s`** | `428.8` | `p50 = 18 µs` |
| **`1_uds_zstd`** | 1 | `72.1k` | `233.6k` | **`298.7k` / `256.1 MiB/s`** | **`372.0`** | **`4.14×` vs baseline (`+27.9%` vs prior)** |
| **`8_uds_raw`** | 8 | `999.8k` | `1.024M` | **`1.071M` / `918.1 MiB/s`** | **`166.7`** | **`+7.1%` vs baseline** |
| **`8_uds_zstd`** | 8 | `294.9k` | `702.6k` | **`939.3k` / `805.0 MiB/s`** | **`146.2`** | **`3.19×` vs baseline (`+33.7%` vs prior)** |
| `32_uds_raw` | 32 | `1.00M` | `1.180M` | **`1.079M` / `924.4 MiB/s`** | `42.0` | `+7.9%` vs baseline |

### 2C. Wire Encoding, Base58, Zstd, 32-Sub Router, Filter & Turbine Microbenchmarks

| Microbenchmark | Linux 16-Core (`amd64`) | Apple M2 (`arm64`) | Improvement |
|---|---|---|---|
| `BenchmarkEncodeBase58_32` (`mr-tron` → table → **unrolled 8×9**) | `674 ns` → `77.2 ns` → **`41.1 ns/op`, `0 allocs`** | `1121 ns` → `86.7 ns` → **`37.5 ns/op`, `0 allocs`** | **`16.4×` Linux / `29.9×` M2** vs `mr-tron` |
| **`BenchmarkDecodeBase58_32` (zero-alloc 9-char chunk)** | **`39.2 ns/op`, `0 B/op`, `0 allocs`** | **`33.9 ns/op`, `0 B/op`, `0 allocs`** | **`~15×` faster** than `solana.PublicKeyFromBase58` |
| `BenchmarkZstdOneShotVsLibzstd` (850B RPC msg) | `libzstd 1173 ns` → **`klauspost 926 ns/op`** | `libzstd 1090 ns` → **`klauspost 865 ns/op`** | Pure Go **21% faster** than CGO `libzstd` |
| `BenchmarkWireEncodeTransactionAndAccount` | `~2100 ns` → **`744 ns/op`, `1344 B/op`, `2 allocs`** | `~2100 ns` → **`647 ns/op`, `1344 B/op`, `2 allocs`** | **`3.2×` faster, `17×` fewer allocs** vs initial |
| `BenchmarkHubDisjoint32Subs` (`hubRouter`, Swiss-mask) | `100.9 µs, 162 allocs` → **`70.9 µs/bank`, `8 allocs`** | `77.9 µs, 162 allocs` → **`60.2 µs/bank`, `8 allocs`** | **`20.3×` fewer allocs** |
| **`BenchmarkHubConcurrentSubscribe32x10k` (`32 × 10k` = `320k` keys)** | **`20.06 ms/op`** (end-to-end TCP: `814.6 ms → 39.5 ms`) | **`22.98 ms/op`** | **`20.6×` faster** concurrent 32-sub subscribe |
| **`bench3_100k_accounts` (`100,000` watched keys)** | `32.4 ms` → `9.62 ms` → **`3.24 ms`**; Hit **`17.9 ns` (`55.8M/s`)** | `16.5 ms` → `4.90 ms` → **`1.64 ms`**; Hit **`15.5 ns` (`64.5M/s`)** | **`10.0×` vs initial (`3.0×` vs single-shard)** compile speedup |
| `BenchmarkMerkleRootZeroAlloc` (Turbine 6-level Merkle shred) | **`1,133 ns/op`, `0 B/op`, `0 allocs`** | **`937 ns/op`, `0 B/op`, `0 allocs`** | Stack `sha256.Sum256`, zero heap allocs |
| `BenchmarkSlotStateCompleteEarlyLast` (2,048 shreds, worst-case) | **`18.7 µs/op`, `18.5 KB`, `9 allocs`** | **`19.5 µs/op`, `18.5 KB`, `9 allocs`** | **`2.28×` faster, `4.0×` less memory** vs Go map |
| `BenchmarkFECRecoveryPrepareInline` (inline `[68]*Shred` FEC set) | **`226 ns/op`, `640 B/op`, `3 allocs`** | **`215 ns/op`, `640 B/op`, `3 allocs`** | Zero per-FEC-set map allocations |
| `BenchmarkRepairScanAtTip` (`data=1000` / `data=20000`, `SlotAssembler.mu`) | **`11.5 µs` / `242.6 µs`**, **`13 allocs/op`** | **`8.8 µs` / `205.6 µs`**, **`13 allocs/op`** | **`10×–148×` fewer allocs**, **`11.3×` less memory** at 20k |

---

### 3A. Live Mainnet Qualification Results

#### Sustained Live Mainnet Tip Delivery (5m Warm-Up + 10m Scored)

| Window | Duration & Slots | Go `zstd` Probe Totals | Stock Rust (`v17.0.3` / crate `12.2.0`) Totals | Intra-Slot Lead (p50 / p95 / p99 / dead) | Finalized `getBlock` Parity |
|---|---|---|---|---|---|
| `warmup` | `300s` (`479487778..479489179`, `1,402` blocks) | `295,423` accts, `552,057` txs (`59,778` ALT, `552,057` logs, `180,631` inner, `380,961` tok, `29,831` ret), `1,402` metas (`bt0=0`), `0` order violations | `5,606` slots, `1,403` Clocks, `359,894` Tokenkeg txs | `136.7 / 223.2 / 263.6 ms` (`dead=0`) | *(warm-up)* |
| `scored_10m` | `600s` (`479489300..479492103`, `2,803` blocks) | `669,708` accts, `1,449,791` txs (`161,408` ALT, `1,449,791` logs, `413,011` inner, `1,061,858` tok, `132,155` ret), `2,803` metas (`bt0=0`), `0` order violations | `11,233` slots, `2,808` Clocks, `998,969` Tokenkeg txs | **`136.9 / 222.6 / 259.8 ms`** (`dead=0`, `lag_conf=-1`) | **`100/100` exact** (`0` mismatches) |

#### Live Mainnet Stack Proof: Mithril → Stock `lamports-dev/richat` v11 → `yellowstone-thorofare` v0.5.0 + 5-Stream `grpc-monitor` + Cold Restart

| Live Mainnet Metric | Pre-Optimization | **Post-Optimization** | Notes |
|---|---:|---:|---|
| 90s Direct Stream Totals | `100%` oracle match | `136,257` txs, `87,554` accts, `420` blocks, **`80/80` `getBlock` exact** | `lag_conf = -1`, `~15 GiB` RSS |
| Stock Richat v11 (`45e8df4`) Downstream | 1 trailing `MismatchTransactions` | **`420` blocks, `0` `MismatchTransactions` warnings** | Full `dragons_mouth` upstream |
| Intra-Slot Lead (`p50`) / `bank_window p50` | `—` / `183.2 ms` | **`149.6 ms` lead / `175.2 ms` window** (`0` discards) | Pre-seal streaming deltas |
| Thorofare `download_time` (`p50 / p90 / p99`) | `256.7 / 307.9 / 355.6 ms` | **`245.0 / 297.6 / 321.3 ms`** | `-34.3 ms` p99 (4-worker UDP + fast repair) |
| Thorofare `replay_time` (`p50 / p99`) | `167.1 / 277.9 ms` | **`158.9 / 250.6 ms`** | `-27.3 ms` p99 (FRODO full-meta adoption) |
| Thorofare Direct vs Downstream Richat Win Rate | `99.5%` accts / `100.0%` txs | **`99.29%` accts / `99.97%` txs** (`60/65` slots) | Mithril direct beats proxy hop by `2–5 ms` |
| 5-Stream `grpc-monitor` Wire Check | PASS | **PASS** (`612` slots: `103` first_shred/completed/processed, `101` created/confirmed/finalized) | Matches `solana-foundation/rpc-latency-monitor` |
| Live `SIGTERM` → Cold `AccountsDB` → `from_slot` | PASS | **PASS** (`1.82s` shutdown, `0` panics, clean restart + drain) | Continuous resume across cold restart |

#### Live Mainnet Base-Branch Note
- Extracting a fresh Epoch 1113 Mainnet snapshot replayed **1,293 consecutive Mainnet Alpenglow slots (`481035493..481036785`)** cleanly before hitting an upstream base-branch bankhash mismatch at slot `481036786` (reproduced identically on unmodified upstream `faaefdba` with `speculation=off` and zero feed code). Rebase onto an Epoch 1113+ `mithril-rpc` base before running live Mainnet tip latency benchmarks for the latest off-lock FEC recovery, `recvmmsg`, paged `shredStore`, `repairScanScratch`, and parallel live-tip entry prefetch changes.

---

### 3B. Interop, Auth, Cross-Restart, Security Hardening & `-race` Verification Matrix

| Suite / Verification | Verified Result |
|---|---|
| **Stock Rust `yellowstone-grpc-client` (`v17.0.3` / crate `12.2.0`) Interop** | Verified `Ping`, `GetVersion` (with `feed` capability JSON), `GetSlot`, `GetBlockHeight`, `GetLatestBlockhash`, `SubscribeReplayInfo`, `--slots`, `--accounts`, and native `--blocks` (`56` live slots & clocks; `30` full Mainnet blocks / `91.97 MB`). |
| **Go Compression, Ordering & `from_slot`** | `136` verified banks (`8ed4c5b5`); `go_zstd` (`31,782` accts, `284` txs, `60,303` entries, `136` metas, `542` slots, `max_slice=64`) & `go_gzip` (`DRAIN_OK`, `slot_completed=136`, `slot_processed=136`, `slot_confirmed=135`, `slot_finalized=135`, `0` order violations, `0` duplicate finalized); unknown `SubscribeRequest` fields -> `Unimplemented`; `from_slot` out-of-range -> `OutOfRange(472666114)`. |
| **Security, Auth & Hardening** | Unconditional unary/stream/recv-goroutine panic recovery; `netutil.LimitListener` pre-auth connection cap (`feed.max_connections`, auto `max(128, max_subscribers*4)`) + `ConnectionTimeout(10s)` + `MaxConnectionIdle(5m)`; atomic `0o600` UDS bind via private `0700` staging dir (no `.tmp` clobber or umask window); non-loopback without `token_file` rejected fail-closed; `0644` `token_file` rejected fail-closed; constant-time SHA-256 token matching; multi-line rotated tokens accepted while missing/wrong rejected (`Unauthenticated`); zero-downtime `token_file` (`O_NOFOLLOW`, `64 KiB` cap) + TLS `GetCertificate` (`O_NOFOLLOW`, `1 MiB` cap, `0600` key, SHA-256 content check without `os.Stat` fast-path) hot-reload via `SIGHUP` and 5s watcher; bounded pre-subscribe timeout (30s) & ping cap (64) + active-stream cap; `zstd` 17-byte header pre-flight + 4 MiB one-shot cap + single-pass 8 MiB-window streaming (zero double-decompression) + production `gzip` registration; `parsePubkeyListBase58` pre-allocation length/limit guard & `<= 64` parts / `<= 128 B` filter name cap; priority `drainUnsubscribes` + O(1) disconnect (`completedSlots`) + O(log G) grace trial-eviction + clean rollback on `MaxUnionKeys`; cryptographically verified `(slot, blockhash)` delegated finality (`Hub.MarkConfirmed` + `bankview.MarkNotarizedByBlockhash`); `MFA4`/`MFA5`/`MFT2` pre-validated bounds & slab-isolated `coldTxModeWire` decode; lossless `Hub.CloseGraceful`/`Server.StopGraceful` drain on clean `SIGINT`/`SIGTERM` + decoupled module context; empty `grpc_listen` module-only (`-tags=modules`) runs with zero gRPC socket. |
| **Cross-Restart Parallel Durable Resume** | Cold restart rejected `from_slot=1` with `OutOfRange(first=472666114)` and resumed `from_slot=472666120..472666249` via 4-worker parallel ordered history replay (`accts=30500 txs=284 metas=130 slots=518`, `slot_confirmed=129`, `slot_finalized=129`, clean drain); skipped-slot parent bridge verified. |
| **`go vet` & `-race -count=1` (Mac & Linux, Default & `-tags=modules`)** | Passed 100% on both Apple M2 (`darwin/arm64`) and 16-core Linux (`amd64`) across `./pkg/feed/...`, `./pkg/bankview`, `./pkg/config`, `./pkg/costmodel`, full `./pkg/replay`, full `./pkg/turbine/...` (including Linux `recvmmsg`, `TestSocketDropsAddsGrowthOnce`, `rsrecover`, `repairsim`), and `./cmd/mithril/node` (default & `-tags=modules`). |

---

### 4. Architecture & Footprint Comparison (Mithril Native Feed vs Reference Geyser Plugin & Richat)

| Dimension | Mithril Native Feed | Reference Geyser Plugin (`yellowstone-grpc-geyser`) | Downstream Proxy (`lamports-dev/richat` v11) |
|---|---|---|---|
| **Mainnet RAM Footprint** | **`~15 GiB`** (live Mainnet; idle gRPC **`32.0 MiB`** vs reference **`470.4 MiB`**) | `256–512 GiB` (localnet idle: `470.4 MiB`, post-load `623.3 MiB`) | Downstream proxy (`~4 GiB`) + upstream node |
| **Plugin ABI / Stability** | Native Go in-process (zero FFI crashes) | C-ABI `.so` (strict compiler/validator ABI match) | C-ABI plugin or gRPC upstream |
| **In-Process Zero-Copy API** | **`11.6–16.5M msgs/s`**, `p50 0.002–0.009 ms` | None | None |
| **Multi-Sub gRPC Throughput (Stock Rust Client)** | **`3.78M` raw (`1.73 GiB/s`) / `2.83M` zstd (`1.30 GiB/s`) msgs/s** (8 TCP streams) | Single-node gRPC fanout | Multi-source mux + filter offload |
| **100k Account Subscribe+Pong (Direct H2H)** | **`12.21 ms`** (`1.56×` faster than reference; in-proc compile **`3.24 ms`** Linux / **`1.64 ms`** M2) | `19.10 ms` (per-sub filter scan) | Multi-source mux + filter offload |
| **Yellowstone Subscriptions** | Full (`accounts`, `slots`, `txs`, `tx_status`, `blocks`, `blocks_meta`, `entry`, `cost_units`, `{vote: true}`, initial ping-only + dynamic updates, `from_slot`, slices, `memcmp`/`datasize`/`lamports`/`token_account_state`) | Full (`geyser.proto` v14) | Full + QUIC + WebSockets |
| **Multi-Sub Routing & Anti-DoS** | 256-sub 8-sharded Swiss-mask `hubRouter` + batched dispatcher + shared `PreparedMsg` & `blockWires` cache + `FilterApplyInterval` (100ms) + 15s pings | Direct client queue routing + `filter_apply_interval` (500ms) | Multi-source mux + filter offload |
| **Security & Ops** | Native TLS 1.2+ hot-reload (`SIGHUP` + 5s), hot-reload `token_file`, `x-client-id` 2m `ResumeGrace`, lossless `CloseGraceful`/`StopGraceful`, `grpc.health.v1`, 19 Prometheus metrics | gRPC + Prometheus | Prometheus + SIGHUP reload |
| **Verification Status** | Direct reference-plugin H2H, stock Rust `12.2.0` throughput/latency, and 16-core Mainnet ABBA verified; live Mainnet tip race for latest Turbine/feed changes pending Epoch 1113+ base rebase | Direct H2H measured on identical 16-core Ryzen host; live Mainnet comparison requires `512 GiB` host in same DC | Qualified downstream of Mithril (`0` `MismatchTransactions`) |

---

## Quick Start for Testing

### 1. Build & Test
```bash
go build -o mithril ./cmd/mithril
go test -race -count=1 ./pkg/arena ./pkg/costmodel ./pkg/feed/... ./pkg/sealevel/... ./pkg/replay/...
```

### 2. Minimal `[feed]` Config (`config.toml`)
```toml
[feed]
enabled = true
grpc_listen = "127.0.0.1:10000"   # or "unix:///run/mithril/feed.sock" (0700 dir, 0600 socket)
# Required on non-loopback TCP (fail-closed, 0600 perms, auto hot-reloads via SIGHUP or 5s watcher):
# token_file = "/path/to/feed.tokens"
# Optional native TLS 1.2+ (auto hot-reloads via SIGHUP or 5s content-digest watcher):
# tls_cert_file = "/path/to/server.crt"
# tls_key_file = "/path/to/server.key"
# max_connections = 0               # 0 = auto max(128, max_subscribers*4)
allow_all_transactions = true
allow_all_accounts = true
full_tx_metadata = true
stream_intra_slot = true
history_resume = true             # backfills beyond resume_slots when [rpc] account_history = true
subscriber_queue_mb = 256
resume_slots = 512
resume_mb = 4096
max_bank_capture_mb = 1024
```

### 3. Connect Any Stock Yellowstone Client
```bash
# Example with stock yellowstone-grpc-client binary (release v17.0.3 / crate 12.2.0):
client --endpoint http://127.0.0.1:10000 subscribe --blocks --slots --blocks-meta --entries
```
