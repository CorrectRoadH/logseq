# ADR 0024: Append-only Tail Log for Local Graph Storage

Date: 2026-12-25
Status: Accepted

## Context

A local graph is a datascript db stored in the `kvs` table of `db.sqlite`: the
nodes of three persistent sorted sets (EAVT, AEVT, AVET), a root at addr 0 and
the tail, i.e. the transactions since the last root, at addr 1.

Every commit rewrote the whole tail. Datascript stores a new root once the tail
holds more datoms than its branching factor, which is 32, so every few edits
rewrote the changed nodes of all three indexes. Nodes are copy-on-write and the
replaced ones stayed in `kvs`.

## Decision

1. The tail is a log in `kvs_tail(seq, content)` with one row per transaction. A
   commit appends its own row. Storing a root empties the log in the same SQLite
   transaction. `logseq.db.sqlite.storage` owns these rows for the db worker and
   the Node CLI.
2. Local graphs store a new root after 512 tail datoms. The connection carries
   the threshold as `:tail-compaction-threshold`. The sync server and temporary
   sync databases rewrite their tail on each commit, so they don't set it and
   keep datascript's threshold.
3. Unreachable nodes are collected when a graph opens, before anything can hold
   an older db value that still reads them.
4. A logged transaction that can't be replayed fails the open and leaves the file
   as it is. Skipping it would lose it for good when the next root empties the
   log.

The source of truth is the root, the nodes reachable from it, and the log.

## Compatibility

- Graphs written before the log open as they are. Their first commit moves the
  tail at addr 1 into the log.
- While the log holds rows, addr 1 holds a marker that older versions can't
  read. They fail to open the graph instead of dropping logged transactions.
- After a root is stored, addr 1 holds an empty tail and older versions can open
  the graph. The "garbage collect graph" command stores a root.
- Snapshot upload builds its own database from datoms and is unaffected.

## Measurements

A 382 MB graph with 1500 single-block edits, on an unoptimized build:

| Edits | Tail datoms | Written per commit | File growth | p99 commit | Reopen |
| --- | --- | --- | --- | --- | --- |
| 30 blocks | 32 | 28.1 KB | 30.8 MB | 8.4 ms | 13 ms |
| 30 blocks | 512 | 8.3 KB | 5.0 MB | 6.9 ms | 62 ms |
| 30 blocks | 2048 | 5.6 KB | 1.5 MB | 4.8 ms | 247 ms |
| whole graph | 32 | 39.4 KB | 47.5 MB | 13.2 ms | 22 ms |
| whole graph | 512 | 25.0 KB | 29.8 MB | 7.7 ms | 166 ms |
| whole graph | 2048 | 16.7 KB | 17.9 MB | 7.3 ms | 552 ms |

The larger tail costs replay time on open, which is why the threshold is 512.

## Not Included

Nodes are still uncompressed transit text in three indexes. Compressing them or
storing them by column would shrink the file further and would make graphs
unreadable for older versions permanently, so it needs its own decision.
