# Reserved holdout split

No independently labeled holdout cases are populated yet. The runner rejects an
empty split rather than substituting development data. Add reviewed JSON packs
with `split: holdout` only after establishing scenario-family separation and a
frozen evaluation configuration. See [LLM_TEST_SUITE.md](../../../../../docs/archive/LLM_TEST_SUITE.md).
