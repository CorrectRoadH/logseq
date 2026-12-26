# datascript

Source of https://github.com/logseq/datascript at
`b08f3a38a7fa519571f488821ac14e1fd4f71b40`, changed only in
`src/datascript/query.cljc`. See
[ADR 0025](../../docs/adr/0025-datascript-query-planning.md).

nbb scripts and the `deps/db` nbb tests use the datascript bundled in
nbb-logseq, which doesn't have these changes. Tests are in
`src/test/datascript/query_plan_test.cljs`.
