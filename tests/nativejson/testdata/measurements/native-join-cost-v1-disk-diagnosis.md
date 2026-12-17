# Local disk-capacity interruption

During the third physical-cost run, Stream Load transaction 27327 failed before
publishing rows. Doris BE warning log reported:

`disk /opt/apache-doris/be/storage on backend 1790283309187 exceed limit usage`

VM filesystem: 79G total, 74G used, 867M available, 99% used. Container memory was
2.963 GiB / 6 GiB. Native BE data occupied 730M; BE logs 288M; FE logs 186M.
Docker reported 55.74 GB in volumes and 6.751 GB in build cache across this shared
qualification VM. These totals include prior project fixtures, not just this run.

The failed partial report is `native-join-cost-v1-final.json` (passed=false,
seven completed observations). Its log is `native-join-cost-v1-disk-failure.log`.
A subsequent attempt after reclaiming only the compiler cache failed at CREATE
TABLE because the backend still reported `capExceedLimit=1`; no cost report was
written by that attempt. Do not count either as a successful test.

Reclaimed only inspected, regenerable BuildKit cache entries, with exact ID
filters and no image/container/volume deletion:

- `sk6toah3wda9gzea1qz63l7uc`: Go compilation cache, 1.567 GB.
- `ehowj23oosdgechd89tox9rny`: obsolete compiled Go output, 469.7 MB.
- `9mmtb46cb0ynf6bkvhkd5kawe`: obsolete compiled Go output, 469.4 MB.
- `dmz2ofbcwkf587wny7m6t82mw`: obsolete compiled Go output, 469.4 MB.
- `kh6bvzw0foom3i5kzgpzqytri`: obsolete compiled Go output, 469.4 MB.
- `9bet93qob6ynitjibuaqub53u`: obsolete compiled Go output, 469.4 MB.

After cleanup: 4.4G available. All raw fixtures, bucket/database volumes, source,
and measurement files remain. No database disk-safety settings were changed.
Rebuilding regenerates removed cache entries. Future scale tests need explicit
disk headroom and retention policy, not repeated unbounded fixture accumulation.
