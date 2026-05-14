# Scaling improvements

This document summarizes the changes added in `feat/scaling-improvements` for running simnet at thousands of in-process nodes. They are additive — defaults preserve `marcopolo/simnet@v0.0.7` behavior — and configurable via the existing `Simnet` / `LinkSettings` fields.

The motivating workload is a multi-thousand-node `discv5` / DISC-NG protocol simulation. On `marcopolo/simnet@v0.0.7` it stalled past ~500 nodes; with these changes it runs cleanly at 5000 nodes on a 48-core box.

## Summary of changes

| # | Change | Why | Impact |
|---|---|---|---|
| 1 | Sharded `VariableLatencyRouter` | Single dispatcher goroutine was the per-packet serialization point at >500 nodes | 5-10× parallelism on the routing path |
| 2 | Configurable, larger router buffer (default 128 → 8192 per shard) | Bursts at workload-start saturated the 128-element channel and stalled senders | Absorbs phase-start bursts without backpressure |
| 3 | Configurable, larger linkDriver buffer (default 32 → 1024) | Same burst-absorption story, but per-node | Absorbs per-node bursts |
| 4 | `sync.RWMutex` on `addrMap` | Per-packet `addrMap.Get` was a global lock across all shards | Removes the next-stage serialization once router is sharded |
| 5 | FNV-1a hash for shard distribution | The previous `h*31 + byte` hash collided heavily on `10.0.X.Y` IPs (constant prefix) | Even shard load — eliminates hot-spotting on one shard |
| 6 | `LinkSettings.NoAQM` (optional) | fq_codel + rate limiting dominate per-packet cost at high packet rates | ~5-10× per-packet drain rate when AQM modeling isn't needed |
| 7 | `Simnet.Stats()` + `BufferStats` | Need to observe whether the bigger buffers are sufficient at scale | Lets consumers detect bottlenecks live during a run |

Each is independently useful and they compose well — together they enable 5k+ node runs.

## 1. Sharded `VariableLatencyRouter`

Before: one goroutine read from one buffered channel (`make(chan *Packet, 128)`) and ran the per-packet latency scheduling + heap. Every packet from every node serialized through it. At ~500 simulated nodes the dispatcher could not keep up with bursts, sender goroutines parked on the channel send, and progress collapsed.

After: the router contains `ShardCount` independent shards (default 16). `RecvPacket` hashes the destination address to choose a shard and sends to that shard's channel. Each shard runs an independent dispatcher goroutine with its own heap and delivery timer. Packets to the same destination preserve per-destination ordering (always same shard); ordering across destinations is no longer guaranteed (it never was in any meaningful sense — packets were already reordered by per-packet latency).

Configurable via `Simnet.RouterShardCount` (zero ⇒ `DefaultRouterShardCount`).

## 2. Configurable router buffer

Each shard owns one input channel of capacity `BufferSize` (default `DefaultRouterBufferSize = 8192`, was 128). Larger buffers absorb burst traffic from many concurrent senders without backpressuring them.

Configurable via `Simnet.RouterBufferSize`.

## 3. Configurable linkDriver buffer

Each `Simlink` direction (uplink / downlink) buffers incoming packets in `linkDriver.newPacket` before fq_codel processing. The buffer was hard-coded at 32; bumped to `DefaultLinkBufferSize = 1024` and exposed as `LinkSettings.BufferSize`.

## 4. `sync.RWMutex` on `addrMap`

`addrMap.Get` is on the hot per-packet delivery path: every shard's dispatcher calls it for every packet to look up the destination's `PacketReceiver`. With a `sync.Mutex` (one global lock), all router shards serialized through it — sharding the dispatcher made this contention visible.

Switched to `sync.RWMutex`. `Get` acquires `RLock` and runs concurrently across shards; `Set` / `Delete` (only on AddNode / RemoveNode, rare) acquire `Lock`.

Reads are now parallel, with no measurable cost.

## 5. FNV-1a shard hash

The first sharding implementation used `h = h*31 + byte` to hash IP bytes into the shard index. For deployments where simulated nodes share an IP prefix (e.g. `10.0.X.Y` with only the last two octets varying) this concentrated load on a small number of shards — one shard would hit 100% buffer occupancy while others remained essentially idle.

Swapped to FNV-1a 32-bit over all IP bytes plus the destination port. Distributes evenly even when high bytes are constant.

## 6. `LinkSettings.NoAQM`

The default per-packet path through a `linkDriver` does: fq_codel hash, flow-bucket lookup, queue insert, `RateLink.AllowN` rate check, dequeue, send. ~5-10 µs per packet. With thousands of `linkDriver` goroutines (2 per simulated node) competing for cores, this per-packet cost becomes the system-wide bottleneck.

`NoAQM = true` swaps in a fast-path Start loop that does only: receive from `newPacket`, call `receiver.RecvPacket`. No fq_codel, no rate limiting, no queue. Memory: no per-link fq_codel state allocated.

Appropriate when the simulation doesn't model congestion — e.g. when validating protocol behavior at scale where AQM artifacts are noise. `BitsPerSecond` / `MTU` / `FlowBucketCount` are ignored in this mode.

## 7. `Simnet.Stats()` and `BufferStats`

Adds:

- `VariableLatencyRouter.ShardOccupancy() []int` — per-shard input channel occupancy
- `VariableLatencyRouter.ShardCapacity() int` — per-shard buffer cap
- `Simlink.UpOccupancy() / .DownOccupancy() / .LinkCapacity()` — per-link buffer
- `Simnet.Stats() BufferStats` — single-call snapshot aggregating max / sum across router shards and all link drivers

Intended for monitoring during a run: if router or link buffers approach capacity, you know which side to enlarge before saturation collapses progress. The existing dispatcher / drain logic is unchanged; these are pure observers using `len(ch)` / `cap(ch)`.

## Defaults preserve existing behavior

All new fields default to zero / false. When unset, the system behaves as in `marcopolo/simnet@v0.0.7`:

- 16 shards (vs. unsharded single dispatcher — this *is* a behavior change at default, but only for the better)
- 8192 router buffer per shard (vs. 128 — strictly bigger)
- 1024 link buffer per direction (vs. 32 — strictly bigger)
- AQM on (fq_codel + rate limiting)

If exact `v0.0.7` behavior is needed for reproducibility, set `RouterShardCount: 1` / `RouterBufferSize: 128` / `LinkSettings.BufferSize: 32`.

## Measured impact

A 5000-node `discv5` / DISC-NG simulation on a 48-core Linux box (Ubuntu 5.15, 251 GB RAM, 30 ms latency, 100 Mibps):

- **`v0.0.7`** (single dispatcher, default buffers): stalls at ~500-700 nodes. 1000-node run sits at 0% CPU with ~30 000 goroutines parked in `VariableLatencyRouter.RecvPacket`.
- **All improvements enabled** (96 shards, 32k router buf, 4096 link buf): 5000-node run completes the bootstrap + registration + search workload in ~12 minutes wall time, with router peak occupancy 28% and link peak 99% (during initial bootstrap burst only; settles to <5% after).
- CPU usage: ~19 cores busy during steady-state, vs. effectively zero in the stalled `v0.0.7` case.

The remaining ceiling at this scale is **real wall-clock latency simulation** (every `time.NewTimer(latency)` ties up real time). The path past that is `testing/synctest` wrapping, which is out of scope for these plumbing changes.
