[◀ SQL Grammar Reference index](index.md) · [Functions overview](functions.md) · **Aggregate functions**

> Complete source-accurate index of names, aliases, and kinds. Per-function **semantics**:
> <https://docs.timeplus.com>. `🟢` = Proton-specific. Generated from **v3.3.1-rc.16** by the
> `sql-grammar-doc` skill.

---

## Aggregate functions

Semantics: https://docs.timeplus.com

Source of truth: `src/AggregateFunctions/` registered against `AggregateFunctionFactory` (functions) and `AggregateFunctionCombinatorFactory` (combinators). This is a name/alias/kind index only — see the docs link for per-function semantics.

🟢 = Proton-specific (streaming-related, `/// proton:` fenced, or a file/function added by Proton). Untagged names are inherited from ClickHouse (Proton renames most to `snake_case`; the ClickHouse `camelCase` spelling is also accepted via a separate compatibility layer, not registered here).

**Counts** (harvested from source): 156 distinct registered aggregate-function names + 21 aliases; 16 combinator registrations (12 inherited, 4 Proton 🟢). Of the 156 names, 23 are Proton-specific (incl. 15 internal `__*_retract` helpers). Names come from `registerFunction("…")` literals (121), quantile `NameXxx::name` structs (30), categorical-association `getName()` structs (4: `contingency`, `cramers_v`, `cramers_v_bias_corrected`, `theils_u`), and `largest_triangle_three_buckets` (registered via a name constant). The ~208 figure sometimes quoted is the raw count of `registerAggregateFunction` string occurrences in `registerAggregateFunctions.cpp` (104 forward declarations + 90 in-loop calls + combinator/streaming entries), i.e. ~104 registration units — not the number of function names.

### Counting & basics
| Function | Aliases | Notes |
|----------|---------|-------|
| `count` | | |
| `sum` | | |
| `sum_with_overflow` | | |
| `sum_kahan` | | |
| `sum_count` | | |
| `avg` | | |
| `avg_weighted` | | |
| `min` | | |
| `max` | | |
| `any` | | |
| `any_last` | | |
| `any_heavy` | | |
| `first_value` | | Case-insensitive; window-function synonym of `any` |
| `last_value` | | Case-insensitive; window-function synonym of `any_last` |
| `earliest` | | 🟢 Case-insensitive synonym of `any` (Proton) |
| `latest` | | 🟢 Case-insensitive synonym of `any_last` (Proton) |
| `single_value_or_null` | | |
| `nothing` | | Internal placeholder aggregate |

### Statistical
| Function | Aliases | Notes |
|----------|---------|-------|
| `var_pop` | | |
| `var_pop_stable` | | |
| `var_samp` | | |
| `var_samp_stable` | | |
| `stddev_pop` | | |
| `stddev_pop_stable` | | |
| `stddev_samp` | | |
| `stddev_samp_stable` | | |
| `covar_pop` | | |
| `covar_pop_stable` | | |
| `covar_samp` | | |
| `covar_samp_stable` | | |
| `corr` | | |
| `corr_stable` | | |
| `skew_pop` | | |
| `skew_samp` | | |
| `kurt_pop` | | |
| `kurt_samp` | | |
| `entropy` | | |
| `rank_corr` | | |
| `categorical_information_value` | | |
| `contingency` | | |
| `cramers_v` | | |
| `cramers_v_bias_corrected` | | |
| `theils_u` | | |
| `analysis_of_variance` | `anova` | |
| `mann_whitney_utest` | | |
| `mean_ztest` | | |
| `student_ttest` | | |
| `welch_ttest` | | |

### Quantiles
| Function | Aliases | Notes |
|----------|---------|-------|
| `quantile` | `median` | |
| `quantiles` | | |
| `quantile_deterministic` | `median_deterministic` | |
| `quantiles_deterministic` | | |
| `quantile_exact` | `median_exact` | |
| `quantiles_exact` | | |
| `quantile_exact_low` | `median_exact_low` | |
| `quantiles_exact_low` | | |
| `quantile_exact_high` | `median_exact_high` | |
| `quantiles_exact_high` | | |
| `quantile_exact_exclusive` | | |
| `quantiles_exact_exclusive` | | |
| `quantile_exact_inclusive` | | |
| `quantiles_exact_inclusive` | | |
| `quantile_exact_weighted` | `median_exact_weighted` | |
| `quantiles_exact_weighted` | | |
| `quantile_timing` | `median_timing` | |
| `quantiles_timing` | | |
| `quantile_timing_weighted` | `median_timing_weighted` | |
| `quantiles_timing_weighted` | | |
| `quantile_t_digest` | `median_tdigest` | |
| `quantiles_t_digest` | | |
| `quantile_t_digest_weighted` | `median_tdigest_weighted` | |
| `quantiles_t_digest_weighted` | | |
| `quantile_b_float16` | `median_bfloat16` | |
| `quantiles_b_float16` | | |
| `quantile_b_float16_weighted` | `median_bfloat16_weighted` | |
| `quantiles_b_float16_weighted` | | |
| `p90` | | 🟢 Proton-fenced; reservoir-sampler 90th percentile |
| `p95` | | 🟢 Proton-fenced; reservoir-sampler 95th percentile |
| `p99` | | 🟢 Proton-fenced; reservoir-sampler 99th percentile |

### Approximate / sketch
| Function | Aliases | Notes |
|----------|---------|-------|
| `unique` | `uniq` | Canonical name is `unique` in Proton; `uniq` is the alias |
| `unique_exact` | `uniq_exact` | |
| `unique_combined` | | |
| `unique_combined64` | | |
| `unique_hll12` | `uniq_hll12` | |
| `unique_theta` | `uniq_theta` | Theta-sketch |
| `unique_up_to` | | |
| `approx_top_k` | `approx_top_k_count` | |
| `approx_top_k_sum` | | |
| `top_k` | | |
| `top_k_weighted` | | |
| `top_k_exact` | | |
| `top_k_exact_weighted` | | |
| `histogram` | | Adaptive-bin histogram |

### Array / collection
| Function | Aliases | Notes |
|----------|---------|-------|
| `group_array` | | |
| `group_array_last` | | |
| `group_array_insert_at` | | |
| `group_array_moving_avg` | `moving_avg` | |
| `group_array_moving_sum` | `moving_sum` | |
| `group_array_sample` | | |
| `group_array_sorted` | | |
| `group_uniq_array` | | |
| `group_concat` | | |
| `group_bit_and` | | |
| `group_bit_or` | | |
| `group_bit_xor` | | |
| `group_bitmap` | | |
| `group_bitmap_and` | | |
| `group_bitmap_or` | | |
| `group_bitmap_xor` | | |

### Sequence & funnel
| Function | Aliases | Notes |
|----------|---------|-------|
| `sequence_match` | | |
| `sequence_count` | | |
| `sequence_next_node` | | |
| `window_funnel` | | |
| `retention` | | |

### Sampling / argmin / argmax
| Function | Aliases | Notes |
|----------|---------|-------|
| `arg_min` | | |
| `arg_max` | | |
| `min_k` | | 🟢 Array of the K smallest values (Proton) |
| `max_k` | | 🟢 Array of the K largest values (Proton) |
| `max_intersections` | | |
| `max_intersections_position` | | |

### ML / regression
| Function | Aliases | Notes |
|----------|---------|-------|
| `simple_linear_regression` | | |
| `stochastic_linear_regression` | | |
| `stochastic_logistic_regression` | | |

### Map aggregates
| Function | Aliases | Notes |
|----------|---------|-------|
| `sum_mapped_arrays` | | |
| `min_mapped_arrays` | | |
| `max_mapped_arrays` | | |
| `sum_map_with_overflow` | | |
| `sum_map_filtered` | | |
| `sum_map_filtered_with_overflow` | | |

### Other
| Function | Aliases | Notes |
|----------|---------|-------|
| `delta_sum` | | |
| `delta_sum_timestamp` | | |
| `bounding_ratio` | | |
| `exponential_moving_average` | | |
| `interval_length_sum` | | |
| `sparkbar` | | Renders a sparkline as text |
| `flameGraph` | | camelCase preserved; builds a flamegraph from stack traces |
| `largest_triangle_three_buckets` | `lttb` | Downsampling |
| `xirr` | | 🟢 Irregular-interval internal rate of return (Proton) |
| `distinct_dynamic_types` | | Distinct types inside a `Dynamic` column |
| `distinct_json_paths` | | |
| `distinct_json_paths_and_types` | | |
| `agg_throw` | | Test/diagnostic: throws with given probability |

### Proton streaming internals 🟢
Internal `__*_retract` helpers (leading `__`, `src/AggregateFunctions/Streaming/`) that maintain retractable state for changelog/streaming aggregation. Not intended for direct use.

| Function | Notes |
|----------|-------|
| `__count_retract` | 🟢 |
| `__avg_retract` | 🟢 |
| `__sum_kahan_retract` | 🟢 |
| `__sum_with_overflow_retract` | 🟢 |
| `__max_retract` | 🟢 |
| `__min_retract` | 🟢 |
| `__max_k_retract` | 🟢 |
| `__min_k_retract` | 🟢 |
| `__arg_max_retract` | 🟢 |
| `__arg_min_retract` | 🟢 |
| `__unique_retract` | 🟢 |
| `__unique_exact_retract` | 🟢 |
| `__group_array_retract` | 🟢 |
| `__group_array_sorted_retract` | 🟢 |
| `__group_uniq_array_retract` | 🟢 |

## Combinators

Suffixes appended to any aggregate function name to transform it, registered against `AggregateFunctionCombinatorFactory` (`registerCombinator`). Proton uses `snake_case` suffixes (except `Resample`, which keeps its ClickHouse spelling).

| Suffix | Combinator | Effect |
|--------|-----------|--------|
| `_if` | If | Adds a trailing boolean predicate arg; only rows where it is true are aggregated. |
| `_array` | Array | Arguments become arrays; the aggregate is applied across all their elements. |
| `_for_each` | ForEach | Applies the aggregate independently to each position of array arguments, returning an array. |
| `_map` | Map | Aggregates per key over `Map`/keyed arguments, returning a map of key → aggregate. |
| `_state` | State | Returns the intermediate aggregation state instead of the final result. |
| `_merge` | Merge | Takes aggregation states as input and merges them into the final result. |
| `_simple_state` | SimpleState | Returns the state as a `SimpleAggregateFunction` value (for `AggregatingMergeTree`-style columns). |
| `_distinct` | Distinct | Deduplicates argument rows before feeding them to the aggregate. |
| `_or_null` | OrFill (OrNull) | Returns `NULL` instead of the default when there are no input rows. |
| `_or_default` | OrFill (OrDefault) | Returns the return-type default instead of `NULL`/empty when there are no input rows. |
| `Resample` | Resample | Buckets rows by a resample key range/step and returns an array of per-bucket aggregates. |
| `_null` | Null | Internal nullability wrapper applied when arguments are `Nullable`; not user-facing. |
| `_time_weighted` | TimeWeighted 🟢 | 🟢 Weights each value by the time interval to the next event (event-time weighting). |
| `_distinct_streaming` | Streaming Distinct 🟢 | 🟢 Streaming-aware distinct: dedup state maintained incrementally across a streaming query. |
| `_distinct_retract` | Streaming DistinctRetract 🟢 | 🟢 Retractable streaming distinct: supports retraction/changelog updates. |
| `_null_retract` | Streaming Null 🟢 | 🟢 Retract-aware nullability wrapper for streaming/changelog aggregation; not user-facing. |
