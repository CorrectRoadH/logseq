# ADR 0025: Bound Index Lookups and Pattern Ordering in Datascript Queries

Date: 2026-12-25
Status: Accepted

## Context

Datascript resolved query clauses strictly in the order written. A variable that
was already bound was used in an index lookup only when its relation had exactly
one tuple. With more tuples, even if all held the same value, the pattern was
scanned without it and hash-joined afterwards. For `[?n ?a ?v]` with `?n` and
`?a` bound that is a scan of the whole graph.

Neither can be fixed from outside the query engine, so datascript's source is
kept in `deps/datascript`.

## Decision

1. A pattern is searched once per distinct bound value when that is expected to
   read less than scanning. One lookup is taken to cost as much as scanning 16
   datoms, and the scan is only followed up to the resulting limit. The hash join
   still runs, so lookups may return more than what joins but never less.
2. Adjacent plain patterns are resolved in the order expected to be cheapest:
   connected to what is bound first, then the one matching the fewest datoms.
   Predicates, functions, rules, `or` and `not` keep their place, because they
   can raise or need bound variables. Patterns also keep their order if one
   variable is used both as an entity and as another kind of value.
3. The `class-instance` rule starts from the class instead of from every tagged
   node, and `has-ref` from the referenced node instead of from the ancestors of
   every block.
4. An `or-join` or `not-join` branch in which some clause matches nothing has no
   result. This used to get lost when the clause shared no variable with the
   join, so the result depended on the order of clauses.

## Measurements

Copy of a real graph with 2.33M datoms, Node.js, milliseconds. Cold is the first
run after opening the graph, warm is the median of later runs.

| Query | Cold before | Cold after | Warm before | Warm after |
|---|---|---|---|---|
| `or-join` with an attribute bound outside, 526 rows | 4883 | 46 | 1242 | 8 |
| `or-join` over 14,766 rows | 5397 | 615–930 | 1666 | 223–302 |
| All attributes of 526 nodes | 3675 | 50–80 | 510 | 11–17 |
| Selective pattern written last | 230 | 35 | 62 | 5 |
| Pages referencing 50 nodes, 62,824 rows | 853 | 91 | 176 | 78 |
| Tag filter | 354 | 220–240 | 168 | 39–45 |
| Task filter | 314 | 174–241 | 156 | 24–26 |
| Page references including nested blocks, 57,337 rows | 2336 | 641 | 2051 | 468 |
| Journal date range | 233 | 8–11 | 63 | 2 |
| Sum over 14,840 nodes | 204 | 219 | 79 | 89 |
| Same with a date condition | 494 | 519 | 143 | 175 |

The last two read most of what they scan, so the bookkeeping is pure overhead.

80,000 random queries were run on this version and on the original one with
decision 4 applied. No result differed. 26 ill-typed queries, which use strings
as entities or refs that don't exist, raised in one version only.

## Consequences

- Updating datascript means updating `deps/datascript` and keeping the changes to
  `query.cljc`.
- Aggregations still read every instance of a tag. Avoiding that needs values
  that are indexed by property, which is a change of the data model.
