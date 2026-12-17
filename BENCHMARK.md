# Performance baseline

This document records **unattested local engineering observations**, not
marketing claims or publication-grade comparative evidence. The standalone
harness and raw local runs are kept in the sibling
`bench-sidera-xray-singbox` Git repository. It is locally committed but has no
publication remote, so its diagnostic bundles are not public evidence. Every
publishable run must identify clean source trees, exact build
commands and flags, configurations, binaries, raw samples, and the harness by
commit and SHA-256.

## 2026-12-18 WSL diagnostic: cross-core comparison on Go 1.27.3

This is an unattested local engineering diagnostic, not publication or
production performance evidence. It was run entirely in WSL2 Linux amd64
(AMD Ryzen 9 5900X; `GOMAXPROCS=2`, `taskset -c 0,1`) with the pinned Go
1.27.3 toolchain (`CGO_ENABLED=0`, release tags, `-trimpath`, release
ldflags `-X runtime.godebugDefault=multipathtcp=0,tlssha1=1
-checklinkname=0`) for every treatment. The harness is the sibling local
`bench-sidera-xray-singbox` repository at `916dbc811a8c`, whose Xray client
template was updated from the removed nested VLESS `settings.vnext` to the
flat `settings` fields so upstream Xray `d0a99089` can run. Bundles are
content-addressed in the sibling repository under `results/` (still no
publication remote): `cross-core-compare-20261218-go1273` and
`transport-compare-20261218-go1273`.

| Role | Revision | Tree SHA-256 | Archive SHA-256 | Binary SHA-256 |
| --- | --- | --- | --- | --- |
| Sidera main | `6830d9b8930423519970e579b5aa37339f903635` | `e8aa682824682fb42abb257f8b8e0aa9dba21dac` | `4bbcd4f0e6340ca4779593d5ba6db1dde2c417aef216d7dbe7b1465710a6191e` | `99bdc2b29d1521e0fd404d70038240d473a6404bedb3873eec91d3a3a96df29a` |
| Sidera pre-port baseline + Go 1.27.3 compat | `6d7760b6d1e56af97cc69594cb96704f2d91dcda` | `f7d03950870be6246392562247f10fcbbb853d72` | `7916851f64d8ce1184768d00697b473148e08db9f3296914ebb7dbc4e2e34147` | `f87e309f995d191a2d68fd4df82e33ebd211bce28926d1a158d99c0ab88324bc` |
| SagerNet/sing-box `testing` | `a5eca4d79c13d8e1e52a38f26a6e758064739354` | `925a799b86305a537fc0a13cea39c0c6f438dfac` | `5dfcb4a93d1af2fcbefff462e0c9c991f080d66f960900241e9c544bc2722321` | `da47f55160c720889cd3ebec37f5ba84668996129fad47f70e66dd01914eba74` |
| XTLS/Xray-core `main` | `d0a99089d135baefd4dc83d57244ca0b407e6d56` | `c5070496a2dab6d99abf29104cf1121ac6dfd6dd` | `e3d5b70d025530a3c3114125e640cf3855cb370765253be6e8f7388589a48665` | `963d8f93f3f5b090e6fac446854dfc5c91b11b16b66c2141424f40cc1a8e648f` |
| Benchmark harness | `916dbc811a8ca10a2e68bcc9c1fd89356771b6bd` | `832b57a76d8c8e19c6787918757c4ee9c1c0cfef` | `105b2c42c36ab586ff5e55c1afeb7741d3e019a3669e352a7d8db6315f0a4886` | `2714db5f3ce66bfbe01feb7661a34caf07e5cdfa88267e334449f95d35dbe723` |

The pre-port baseline is `86181a8627eee0f179b1d490ef1e5cced6f047d1` plus
`6d7760b6d1e5` (`agent/go1.27.3-baseline-compat`), which backports the same
Go 1.27.3 compatibility change already in main (`d6940db8f`, content
identical to `517edd388` on the superseded branch): drop the removed
`tlsunsafeekm=1` GODEBUG from `release/LDFLAGS`,
`cmd/internal/build_shared/flags.go` and the four
`experimental/libbox/ffi.json` ldflags entries; move `tailscale` to
`v1.92.4-sing-box-1.13-mod.10` and `sing-vmess` to
`v0.2.9-20261019223527-a0c58542bd9d` (whose module graph no longer pins
`go-json-experiment/json@20250813`, which fails on Go 1.27 with
`undefined: json.SkipFunc` and `undefined: json.DiscardUnknownMembers`);
and raise the `go` directive to 1.25.0. `go mod tidy` is clean in both
modules. The earlier same-day bundles `cross-core-compare-20261218` and
`transport-compare-20261218` are kept in `results/`: they used the same
baseline built with Go 1.26.5 and are superseded by the Go 1.27.3 bundles.

Correctness matrix (rounds 1, connect-n 4, duration 500 ms, warmup 100 ms,
UDP count 12, DNS count 8, seed 2026121803): 4 treatments × 9 scenarios =
**36/36** cells completed without error (socks-direct, vless-tcp, vless-tls,
vless-reality, udp-direct, vless-xudp, dns-udp, dns-tcp,
dns-udp-tcp-fallback). All 8 UDP cells recorded oracle valid=12, lost=0,
duplicates=0, corrupt=0. All 12 DNS cells returned 8 responses with zero
timeouts or mismatches, and the fallback cell reported
expected/attempted/succeeded 1/1/1 for every treatment. Bundle status
`complete`, 114 records; `report.json` SHA-256
`067e6896ecc61625cd02447a8aef6fdef5331aa3a5ce31c8942b48c91ca5c527`;
`artifact-manifest.json` SHA-256
`927d05a8255722be4a8c04d75a3c5cf1ce4be2bb2aab0f3fa63ed01cf9144856`.
`interop/STATUS.json` and `tun/STATUS.json` remain `not_run`.

Transport diagnostic (rounds 6, connect-n 10, duration 1 s, warmup 200 ms,
seed 2026121806): 2 scenarios × 5 treatments × 6 balanced restarted blocks
= **60/60** cells complete, zero failed. Treatments were `sidera`
(`6830d9b8`), byte-identical alias `sidera-aa` for A/A calibration,
`sidera-before` (the compat baseline above), `sing-box` (`a5eca4d79c`) and
`xray` (`d0a99089`). Bundle status `complete`, 253 records; `report.json`
SHA-256 `fb92e1188827635b8fb03caf098ea7fba0c8040996d1c2fa0b562e3f181ebb2e`;
`artifact-manifest.json` SHA-256
`4a4cd704f76cfe748084b912c000c7931d62e44ad3ed035dd39a26b5d033ce4a`;
descriptive medians and paired rows are in the bundle's `summary.json`.
Two earlier attempts with the same parameters (seeds 2026121804 and
2026121805) were discarded as infrastructure failures: each recorded two
Xray REALITY `warmup failed: bytes=0 errors=1 streams=0` cells after a ~5 s
timeout, and multiple cells of different treatments showed 1.7–4.3 s stalls
between config write and server start. The clean rerun (seed 2026121806)
had none (a 20 ms-tick watchdog pinned off the measured CPUs logged no
overshoot above 150 ms), so those stalls are treated as host scheduling
noise rather than a treatment effect.

Descriptive medians across the six blocks:

| VLESS/TCP | CONNECT p50 (ms) | TTFB p50 (ms) | 1 stream (Mbps) | 8 streams (Mbps) | Client peak RSS (MiB) | Server peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| sidera | 0.536 | 0.989 | 15165 | 17702 | 50.9 | 56.8 |
| sidera-aa | 0.504 | 0.973 | 14970 | 17987 | 50.2 | 56.4 |
| sidera-before | 0.560 | 0.938 | 15550 | 18310 | 50.9 | 57.4 |
| sing-box | 0.517 | 0.994 | 14840 | 17585 | 49.9 | 56.4 |
| xray | 0.347 | 0.880 | 11906 | 13140 | 33.1 | 33.7 |

| VLESS/REALITY | CONNECT p50 (ms) | TTFB p50 (ms) | 1 stream (Mbps) | 8 streams (Mbps) | Client peak RSS (MiB) | Server peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| sidera | 3.237 | 3.630 | 7690 | 8418 | 57.8 | 54.2 |
| sidera-aa | 3.149 | 3.530 | 6984 | 8421 | 57.2 | 54.4 |
| sidera-before | 3.140 | 3.387 | 6978 | 8254 | 58.5 | 55.6 |
| sing-box | 3.065 | 3.300 | 7032 | 8566 | 57.4 | 54.0 |
| xray | 1.362 | 3.142 | 5134 | 7073 | 35.3 | 36.7 |

Paired log-ratio analysis against `sidera`: median paired change in percent,
asterisk marks rows outside the heuristic threshold
`max(log 1.05, latency log(1 + 0.10 ms / median), 3 × 1.4826·MAD(log
sidera-aa / sidera))`. Thresholds are not confidence intervals.

| Scenario | Metric | Threshold | sidera-aa | sidera-before | sing-box | xray |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| vless-tcp | connect_p50_ms | 38.7% | -8.0% | -2.0% | +3.9% | -38.4%* |
| vless-tcp | ttfb_p50_ms | 28.8% | -4.2% | -7.1% | +2.6% | -8.9% |
| vless-tcp | throughput_1_mbps | 32.9% | +4.1% | +2.5% | +0.7% | -20.9% |
| vless-tcp | throughput_8_mbps | 5.0% | +1.2% | +3.4% | +3.3% | -24.3%* |
| vless-reality | connect_p50_ms | 36.6% | -2.0% | -0.5% | -7.8% | -61.9%* |
| vless-reality | ttfb_p50_ms | 8.2% | -1.8% | -8.2%* | -8.9%* | -13.6%* |
| vless-reality | throughput_1_mbps | 35.5% | -6.3% | -10.6% | -9.3% | -34.6%* |
| vless-reality | throughput_8_mbps | 8.1% | +1.4% | +0.7% | +1.4% | -17.1%* |

In this single run, `sidera-before` and `sing-box` estimate REALITY TTFB
about 8–9% lower than `sidera`, crossing a narrow 8.2% threshold derived
from three times the A/A dispersion; every other `sidera-before` and
`sing-box` estimate stays within its threshold. Xray crosses thresholds on
REALITY TTFB (lower), REALITY 1- and 8-stream throughput (lower), TCP
8-stream throughput (lower) and both CONNECT p50 rows (lower); its client
and server peak RSS are also lower. These single-run, six-block threshold
crossings are diagnostic flags only: they are not confidence intervals and
support no superiority, equivalence or regression claim. Cross-core
CONNECT latency is not strictly equivalent where an implementation dials
lazily; TTFB is the intended end-to-end latency.

## 2026-09-05 verified optimization closure

Tested production source: `17ad9f492a41e37ad311a56945c468fc1653497f`.
Harness source: `d7981b1943242bd690d3947f241205f73251834e`.
Independent Astra review **APPROVE** applies to these code revisions and the
saved, scoped WSL controls—not publication or production performance claims.
The sibling harness contains the durable index at `evidence/20260905/README.md`.

- Successful complete/fragmented TLS sniffing saves **616 B/op and 8 allocations**.
- XOR writes of 16/32 KiB drop from **16384/32768 to 64 B/op**; tiny and
  oversized writes retain baseline allocation costs. The initial unconditional
  pooling regression is preserved, not omitted from the record.
- A separate 10,000-write XOR burst/explicit-GC probe records retained heap,
  PSS and USS. It is not daemon RSS or memory-pressure evidence.
- Final Windows default and low-memory release-profile race suites, Linux
  default race suite, and full Linux amd64/arm64/386 plus Windows amd64 builds
  passed. Harness final Windows/Linux race and Linux 386 non-race suites passed.
- Clean pinned Sidera/sing-box/Xray diagnostics pass **27/27** cells; clean
  Sidera↔Xray REALITY passes both directions. Six balanced before/after/A/A
  transport rounds pass **36/36** cells. All analyzed timing effects are inside
  the pre-existing A/A noise thresholds: **no end-to-end speedup or equivalence
  claim** follows from this run.
- Seven guarded gVisor TUN cells pass positive, link-down negative and restored
  positive controls, with invocation-bound results, fresh same-interface RX/TX
  deltas, artifact hashes and a zero-survivor cleanup snapshot. The fixture
  confines ingress and explicitly restores saved routes; this does **not** prove
  default routing fallback, automatic link-flap recovery, DNS hijacking, or
  arbitrary-delay duplicate detection (UDP observation is bounded to 50 ms).

Publication still needs appropriate native/two-host cross-core measurements,
Windows Wintun and constrained-memory daemon runtime coverage. Release-profile
build success is not runtime validation of every architecture. Historical runs
below retain their original scope and are not upgraded by this closure.

## Corrected methodology

The current harness uses each core as its own SOCKS client and, for VLESS
scenarios, its own server. The sink exposes a duration-controlled stream.
Connections are prepared before a shared start timestamp, so throughput no
longer depends on repeated fixed-size HTTP bodies or EOF propagation.

Metrics and correctness evidence recorded by the engineering harness include:

- SOCKS CONNECT reply latency (not HTTP TTFB)
- end-to-end HTTP TTFB
- one- and eight-stream goodput
- UDP/XUDP byte-integrity, loss, duplicate and corruption accounting
- DNS UDP, TCP and forced truncation-to-TCP fallback
- Linux CPU/RSS/PSS/USS telemetry, with explicit unavailable status elsewhere
- explicit process-readiness, cleanup and correctness/error counts

All implementations use a SOCKS inbound and equivalent TLS trust/name checks.
Xray is not singled out for a splice override. Cross-core CONNECT latency is
reported but is not equivalent when one implementation lazily dials the
upstream; TTFB is the intended end-to-end latency.

The harness now fails closed on response integrity, stale readiness,
process-tree cleanup, incomplete bundles and missing publication pins. That
does not make old retained runs publishable: they predate these gates, and a
new comparative publication still requires predeclared hashes, a real harness
remote, A/A calibration, balanced blocks and native Linux/two-host telemetry.

## 2026-08-24 WSL2 observations (unattested)

The following values are transcribed from local engineering reports. They are
not release claims, have no confidence intervals, and must not be used to infer
equivalence, superiority, causation, or expected production performance.

Environment recorded for the main run: Linux amd64 under WSL2, AMD Ryzen 9
5900X, and `go1.26.5-X:nodwarf5`. Candidate source was `4e23d366` plus
uncommitted changes. The main manifest reports dirty Sidera and Xray trees and
an unknown sing-box source identity; its harness source also does not match the
current unversioned harness. Binary hashes identify those local artifacts only
and are not published in this repository.

Unattested seven-round VLESS/REALITY medians from local run
`20260824-065609`:

| Core | TTFB p50 | 1 stream | 8 streams | Client RSS | Server RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sidera full | 3.43 ms | 6.18 Gbps | 17.43 Gbps | 56.7 MiB | 54.7 MiB |
| sing-box v1.13.14 | 3.34 ms | 6.31 Gbps | 17.83 Gbps | 45.1 MiB | 43.3 MiB |
| Xray `6e3322d2` | 3.82 ms | 4.50 Gbps | 16.44 Gbps | 38.9 MiB | 40.0 MiB |

The Sidera and sing-box point estimates differ by roughly 2–3% in this one
cell. Without A/A calibration, balanced paired blocks, or uncertainty bounds,
that observation cannot establish equivalence or a regression threshold. RSS
values are sampled main-process `VmRSS`; they do not establish why the
artifacts differ.

The superseded early Windows smoke was unattested. A later integrated
diagnostic bundle is recorded below with hashes and retained bidirectional
interop output.

Unattested values from local one-core run `20260824-one-core`
(`taskset -c 0`, `GOMAXPROCS=1`):

| Core | TTFB p50 | 1 stream | 8 streams | Client RSS |
| --- | ---: | ---: | ---: | ---: |
| Sidera full | 4.05 ms | 3.11 Gbps | 3.52 Gbps | 52.2 MiB |
| sing-box | 3.86 ms | 3.27 Gbps | 3.51 Gbps | 40.9 MiB |
| Xray | 4.09 ms | 2.12 Gbps | 3.12 Gbps | 33.9 MiB |

That result directory has no colocated version manifest. It pins client,
server, and sink to one CPU and is a stress smoke, not an isolated client
CPU-cost measurement.

## Final integrated correctness smoke

Diagnostic bundle `20260824-141906-721724700-928` used clean Sidera
`2777ab72`, sing-box `f60f3728`, Xray `6e3322d2`, and locally committed harness
`a563549a`. All 27 implementation/scenario cells completed without a recorded
error across SOCKS direct, VLESS TCP/TLS/REALITY, UDP direct, VLESS/XUDP, DNS
UDP/TCP and DNS truncation fallback. REALITY interop passed in both directions.

This was deliberately one short Windows block, so it is a correctness smoke,
not comparative performance evidence. Its content-addressed files include:

- `report.json` SHA-256 `3600a5b8b4244565156aec861d91bce87100cf32a75065bd6235030688776053`;
- `artifact-manifest.json` SHA-256 `c3f1f7f0b47598802cd917e9dbb9c53cd33d423c9a508270e3645a2797f391c8`;
- bundle status `complete`, 156 records, zero failed cells; and
- TUN status `scaffold_only_not_run` rather than a fabricated pass.

## Balanced A/A diagnostic

Bundle `20260824-142746-653115700-957` used final Sidera `cfa87adc`, two
byte-identical Sidera treatments, sing-box and Xray in four seeded balanced
rounds for VLESS TCP and REALITY. All 32 cells and bidirectional REALITY
interop passed. Median point estimates were:

| Scenario / core | TTFB p50 | 1 stream | 8 streams |
| --- | ---: | ---: | ---: |
| VLESS TCP / Sidera combined | 2.12 ms | 0.99 Gbps | 8.52 Gbps |
| VLESS TCP / sing-box | 2.04 ms | 1.02 Gbps | 8.50 Gbps |
| VLESS TCP / Xray | 2.14 ms | 1.42 Gbps | 8.61 Gbps |
| REALITY / Sidera combined | 5.20 ms | 1.20 Gbps | 7.60 Gbps |
| REALITY / sing-box | 4.61 ms | 1.14 Gbps | 7.63 Gbps |
| REALITY / Xray | 5.22 ms | 1.07 Gbps | 5.06 Gbps |

The byte-identical Sidera A/A median absolute variation was 2.01% / 7.80% /
4.22% for TCP TTFB / 1-stream / 8-stream, and 11.30% / 7.99% / 0.73% for the
same REALITY metrics. This demonstrates why the point estimates cannot support
fine-grained latency or single-stream claims. The bundle is complete with 207
records; `report.json` SHA-256 is
`23655cf5fd406dfda08da6486120fbfdf359ef66db821ee716e01dc3bc32758b` and
`artifact-manifest.json` SHA-256 is
`680ceb1b834bf0c960574815cf92354a01efdaf9b2afae903ffadc073638d694`.

A later privileged WSL run executed the 7-cell gVisor TUN matrix against Sidera
`c75c79a2` and recorded `executed_all_selected_passed`. Cells covered direct UDP,
VLESS/XUDP, DNS UDP/TCP/fallback, and VLESS TCP download/upload. Plan SHA-256
`3dbf0353d6987710118157ee5d5e2806ab33481a17e03155b1ba15e5e6c72c23`. This is
correctness evidence only: WSL, one DUT implementation, no publication telemetry.

## Low-memory artifact observations (unattested)

`release/LOW_MEMORY_BUILD_TAGS` defines an additive artifact for low-RAM
systems. Final stripped Windows builds from `2777ab72` were 36,699,648 bytes
versus 80,538,112 bytes full (54.43% smaller). This is an artifact-size fact,
not an RSS or throughput claim. Earlier unmanifested local smoke runs suggested:

- a stripped Linux binary of about 35 MiB versus 76 MiB full;
- sampled SOCKS/VLESS client RSS about 17–19 MiB lower; and
- full-CPU point estimates within a few percent in separate runs.

The low-memory and one-core-low-memory result directories have no colocated
source/build/binary manifest. These observations cannot support a quantitative
memory saving, a causal feature-footprint claim, or a throughput trade-off. The
separate one-core smoke was too variable even for a local estimate. The
low-memory artifact therefore remains opt-in, and the full profile is not
silently stripped.

## Publication gate still required

Before making comparative, superiority, equivalence, or low-end-readiness
claims:

1. publish the committed harness to a pinned remote and benchmark clean,
   immutable commits using official Go 1.27.3;
2. retain source archives, complete commands/environments/configurations, raw
   samples, logs, and SHA-256 values for every source tree, harness, and binary;
3. run on native Linux for PID ownership and PSS/USS/CPU evidence; Windows
   intentionally marks those publication telemetry fields unavailable;
4. run balanced randomized paired blocks only after byte-identical A/A noise
   calibration, preserving failed pairs as infrastructure failures;
5. collect CPU seconds/GiB, PSS/USS, Go heap/GC, idle/load/drain memory, errors,
   and actual phase durations;
6. run production-splice and uniformly userspace-only cells on netns/veth or
   two hosts, plus full/low, 1/2-core, memory-pressure, TCP/UDP/TUN, churn,
   reload, long-duration, and directed cross-core interoperability matrices;
7. publish analysis rules and confidence intervals before inspecting final
   comparative results.

The superseded fixed-64-MiB loopback numbers must not be used to claim that
Xray is tens of times slower. Current evidence supports engineering diagnosis
only.
