# Loro peer-id probe

Two Loro documents each insert N characters at position 0, with no sync. Then each
imports the other's update, and the probe prints the time of each import for a list
of peer-id pairs. This is the `same_region` cell of the divergence sweep, with no
Replicant code.

    cargo run --release -- 10000

On 2026-11-07, with loro 1.17.1, each import took either about 10 ms or about 4,300
ms, and the result was fixed for each pair of peer ids. See the dated observation in
`docs/divergence-sweep.md`.

On 2026-12-26, with loro 1.21.3, all 42 imports were fast. The fix is in
loro-dev/loro#1336. The probe now uses 1.21.3.

| N | 1.17.1, fast | 1.17.1, slow | 1.21.3, all imports |
|---|---|---|---|
| 1,000 | about 1 ms | about 35 ms | 0.6 to 1.6 ms |
| 10,000 | about 10 ms | about 4,300 ms | 6.4 to 10.8 ms |

To see the slow imports again, set `loro = "=1.17.1"` in `Cargo.toml`. For the cause,
see [`tools/findings/README.md`](../findings/README.md).
