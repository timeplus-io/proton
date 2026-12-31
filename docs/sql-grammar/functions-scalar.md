[◀ SQL Grammar Reference index](index.md) · [Functions overview](functions.md) · **Scalar functions**

> Complete source-accurate index of names, aliases, and kinds. Per-function **semantics**:
> <https://docs.timeplus.com>. `🟢` = Proton-specific. Generated from **v3.3.1-rc.16** by the
> `sql-grammar-doc` skill.

---

## Scalar functions

> Source-accurate index of regular (scalar) functions registered with `FunctionFactory` under `src/Functions/`. Names are the Proton snake_case forms as declared in source. Semantics for every function: https://docs.timeplus.com

- Distinct function names: **1062**  ·  registered aliases: **42**  ·  `REGISTER_FUNCTION(...)` units: **628** (one unit registers many functions, so the name count is expectedly higher).
- 🟢 = Proton-specific (not stock ClickHouse). Untagged rows are inherited from ClickHouse.
- Aliases are additionally-callable names for the canonical function; they are not counted as distinct functions.

### Arithmetic & math
| Function | Aliases | Notes |
|----------|---------|-------|
| `abs` |  |  |
| `acos` |  |  |
| `acosh` |  |  |
| `asin` |  |  |
| `asinh` |  |  |
| `atan` |  |  |
| `atan2` |  |  |
| `atanh` |  |  |
| `cbrt` |  |  |
| `cos` |  |  |
| `cosh` |  |  |
| `count_digits` |  |  |
| `degrees` |  |  |
| `divide` |  |  |
| `divide_decimal` |  |  |
| `divide_or_null` |  |  |
| `erf` |  |  |
| `erfc` |  |  |
| `exp` |  |  |
| `exp10` |  |  |
| `exp2` |  |  |
| `factorial` |  |  |
| `gcd` |  |  |
| `hypot` |  |  |
| `int_div` |  |  |
| `int_div_or_null` |  |  |
| `int_div_or_zero` |  |  |
| `int_exp10` |  |  |
| `int_exp2` |  |  |
| `is_decimal_overflow` |  |  |
| `is_finite` |  |  |
| `is_infinite` |  |  |
| `is_nan` |  |  |
| `lcm` |  |  |
| `lgamma` |  |  |
| `log` | `ln` |  |
| `log10` |  |  |
| `log1p` |  |  |
| `log2` |  |  |
| `minus` |  |  |
| `modulo` | `mod` |  |
| `modulo_legacy` |  |  |
| `modulo_or_null` | `mod_or_null` |  |
| `modulo_or_zero` |  |  |
| `multiply` |  |  |
| `multiply_decimal` |  |  |
| `negate` |  |  |
| `plus` |  |  |
| `positive_modulo` | `pmod` |  |
| `positive_modulo_or_null` | `pmod_or_null` |  |
| `pow` | `power` |  |
| `radians` |  |  |
| `sign` |  |  |
| `sin` |  |  |
| `sinh` |  |  |
| `sqrt` |  |  |
| `tan` |  |  |
| `tanh` |  |  |
| `tgamma` |  |  |

### Rounding
| Function | Aliases | Notes |
|----------|---------|-------|
| `ceil` | `ceiling` |  |
| `floor` |  |  |
| `round` |  |  |
| `round_age` |  |  |
| `round_bankers` |  |  |
| `round_down` |  |  |
| `round_duration` |  |  |
| `round_to_exp2` |  |  |
| `trunc` | `truncate` |  |

### Comparison & logical
| Function | Aliases | Notes |
|----------|---------|-------|
| `and` |  |  |
| `empty` |  |  |
| `equals` |  |  |
| `global_in` |  |  |
| `global_in_ignore_set` |  |  |
| `global_not_in` |  |  |
| `global_not_in_ignore_set` |  |  |
| `global_not_null_in` |  |  |
| `global_not_null_in_ignore_set` |  |  |
| `global_null_in` |  |  |
| `global_null_in_ignore_set` |  |  |
| `greater` |  |  |
| `greater_or_equals` |  |  |
| `in` |  |  |
| `in_ignore_set` |  |  |
| `less` |  |  |
| `less_or_equals` |  |  |
| `not` |  |  |
| `not_empty` |  |  |
| `not_equals` |  |  |
| `not_in` |  |  |
| `not_in_ignore_set` |  |  |
| `not_null_in` |  |  |
| `not_null_in_ignore_set` |  |  |
| `null_in` |  |  |
| `null_in_ignore_set` |  |  |
| `or` |  |  |
| `xor` |  |  |

### Conditional
| Function | Aliases | Notes |
|----------|---------|-------|
| `case_with_expr` |  |  |
| `case_with_expression` |  |  |
| `case_without_expr` |  |  |
| `case_without_expression` |  |  |
| `coalesce` |  |  |
| `greatest` |  |  |
| `if` |  |  |
| `if_not_finite` |  |  |
| `if_null` |  |  |
| `least` |  |  |
| `max2` |  |  |
| `min2` |  |  |
| `multi_if` |  |  |
| `null_if` |  |  |
| `transform` |  |  |

### Type conversion
| Function | Aliases | Notes |
|----------|---------|-------|
| `__cast` |  |  |
| `_accurate_cast` |  |  |
| `_accurate_cast_or_null` |  |  |
| `_cast` |  |  |
| `accurate_cast` |  |  |
| `accurate_cast_or_default` |  |  |
| `accurate_cast_or_null` |  |  |
| `cast` |  |  |
| `dateTime64ToSnowflake` |  |  |
| `dateTimeToSnowflake` |  |  |
| `json_cast` |  | 🟢 Proton-specific |
| `parse_datetime` |  |  |
| `parse_datetime32_best_effort` |  |  |
| `parse_datetime32_best_effort_or_null` |  |  |
| `parse_datetime32_best_effort_or_zero` |  |  |
| `parse_datetime64_best_effort` |  |  |
| `parse_datetime64_best_effort_or_null` |  |  |
| `parse_datetime64_best_effort_or_zero` |  |  |
| `parse_datetime64_best_effort_us` |  |  |
| `parse_datetime64_best_effort_us_or_null` |  |  |
| `parse_datetime_best_effort` |  |  |
| `parse_datetime_best_effort_or_null` |  |  |
| `parse_datetime_best_effort_or_zero` |  |  |
| `parse_datetime_best_effort_us` |  |  |
| `parse_datetime_best_effort_us_or_null` |  |  |
| `parse_datetime_best_effort_us_or_zero` |  |  |
| `parse_datetime_in_joda_syntax` |  |  |
| `parse_time_delta` |  |  |
| `reinterpret` |  |  |
| `reinterpret_as_date` |  |  |
| `reinterpret_as_datetime` |  |  |
| `reinterpret_as_fixed_string` |  |  |
| `reinterpret_as_float32` |  |  |
| `reinterpret_as_float64` |  |  |
| `reinterpret_as_int128` |  |  |
| `reinterpret_as_int16` |  |  |
| `reinterpret_as_int256` |  |  |
| `reinterpret_as_int32` |  |  |
| `reinterpret_as_int64` |  |  |
| `reinterpret_as_int8` |  |  |
| `reinterpret_as_string` |  |  |
| `reinterpret_as_uint128` |  |  |
| `reinterpret_as_uint16` |  |  |
| `reinterpret_as_uint256` |  |  |
| `reinterpret_as_uint32` |  |  |
| `reinterpret_as_uint64` |  |  |
| `reinterpret_as_uint8` |  |  |
| `reinterpret_as_uuid` |  |  |
| `snowflakeToDateTime` |  |  |
| `snowflakeToDateTime64` |  |  |
| `to_bool` |  |  |
| `to_bool_or_default` |  |  |
| `to_column_type_name` |  |  |
| `to_date` |  |  |
| `to_date16` |  |  |
| `to_date32` |  |  |
| `to_date32_or_default` |  |  |
| `to_date32_or_null` |  |  |
| `to_date32_or_zero` |  |  |
| `to_date_or_default` |  |  |
| `to_date_or_null` |  |  |
| `to_date_or_zero` |  |  |
| `to_datetime` |  |  |
| `to_datetime32` |  |  |
| `to_datetime64` |  |  |
| `to_datetime64_or_default` |  |  |
| `to_datetime64_or_null` |  |  |
| `to_datetime64_or_zero` |  |  |
| `to_datetime_or_default` |  |  |
| `to_datetime_or_null` |  |  |
| `to_datetime_or_zero` |  |  |
| `to_decimal` |  |  |
| `to_decimal128` |  |  |
| `to_decimal128_or_default` |  |  |
| `to_decimal128_or_null` |  |  |
| `to_decimal128_or_zero` |  |  |
| `to_decimal256` |  |  |
| `to_decimal256_or_default` |  |  |
| `to_decimal256_or_null` |  |  |
| `to_decimal256_or_zero` |  |  |
| `to_decimal32` |  |  |
| `to_decimal32_or_default` |  |  |
| `to_decimal32_or_null` |  |  |
| `to_decimal32_or_zero` |  |  |
| `to_decimal64` |  |  |
| `to_decimal64_or_default` |  |  |
| `to_decimal64_or_null` |  |  |
| `to_decimal64_or_zero` |  |  |
| `to_fixed_string` |  |  |
| `to_float` |  |  |
| `to_float32` |  |  |
| `to_float32_or_default` |  |  |
| `to_float32_or_null` |  |  |
| `to_float32_or_zero` |  |  |
| `to_float64` |  |  |
| `to_float64_or_default` |  |  |
| `to_float64_or_null` |  |  |
| `to_float64_or_zero` |  |  |
| `to_int` |  |  |
| `to_int128` |  |  |
| `to_int128_or_default` |  |  |
| `to_int128_or_null` |  |  |
| `to_int128_or_zero` |  |  |
| `to_int16` |  |  |
| `to_int16_or_default` |  |  |
| `to_int16_or_null` |  |  |
| `to_int16_or_zero` |  |  |
| `to_int256` |  |  |
| `to_int256_or_default` |  |  |
| `to_int256_or_null` |  |  |
| `to_int256_or_zero` |  |  |
| `to_int32` |  |  |
| `to_int32_or_default` |  |  |
| `to_int32_or_null` |  |  |
| `to_int32_or_zero` |  |  |
| `to_int64` |  |  |
| `to_int64_or_default` |  |  |
| `to_int64_or_null` |  |  |
| `to_int64_or_zero` |  |  |
| `to_int8` |  |  |
| `to_int8_or_default` |  |  |
| `to_int8_or_null` |  |  |
| `to_int8_or_zero` |  |  |
| `to_ipv4` |  |  |
| `to_ipv4_or_default` |  |  |
| `to_ipv4_or_null` |  |  |
| `to_ipv4_or_zero` |  |  |
| `to_ipv6` |  |  |
| `to_ipv6_or_default` |  |  |
| `to_ipv6_or_null` |  |  |
| `to_ipv6_or_zero` |  |  |
| `to_json_string` |  |  |
| `to_low_cardinality` |  |  |
| `to_string` |  |  |
| `to_string_cut_to_zero` |  |  |
| `to_type_name` |  |  |
| `to_uint128` |  |  |
| `to_uint128_or_null` |  |  |
| `to_uint128_or_zero` |  |  |
| `to_uint16` |  |  |
| `to_uint16_or_default` |  |  |
| `to_uint16_or_null` |  |  |
| `to_uint16_or_zero` |  |  |
| `to_uint256` |  |  |
| `to_uint256_or_default` |  |  |
| `to_uint256_or_null` |  |  |
| `to_uint256_or_zero` |  |  |
| `to_uint32` |  |  |
| `to_uint32_or_default` |  |  |
| `to_uint32_or_null` |  |  |
| `to_uint32_or_zero` |  |  |
| `to_uint64` |  |  |
| `to_uint64_or_default` |  |  |
| `to_uint64_or_null` |  |  |
| `to_uint64_or_zero` |  |  |
| `to_uint8` |  |  |
| `to_uint8_or_default` |  |  |
| `to_uint8_or_null` |  |  |
| `to_uint8_or_zero` |  |  |
| `to_uuid` |  |  |
| `to_uuid_or_default` |  |  |
| `to_uuid_or_null` |  |  |
| `to_uuid_or_zero` |  |  |

### Date & time
| Function | Aliases | Notes |
|----------|---------|-------|
| `__to_time` |  | 🟢 Proton-specific |
| `add_days` |  |  |
| `add_hours` |  |  |
| `add_interval` |  |  |
| `add_microseconds` |  |  |
| `add_milliseconds` |  |  |
| `add_minutes` |  |  |
| `add_months` |  |  |
| `add_nanoseconds` |  |  |
| `add_quarters` |  |  |
| `add_seconds` |  |  |
| `add_tuple_of_intervals` |  |  |
| `add_weeks` |  |  |
| `add_years` |  |  |
| `boot_time` |  |  |
| `date` |  |  |
| `date_diff_within` |  |  |
| `date_name` |  |  |
| `date_trunc` |  |  |
| `format_datetime` |  |  |
| `format_datetime_in_joda_syntax` |  |  |
| `from_modified_julian_day` |  |  |
| `from_modified_julian_day_or_null` |  |  |
| `from_unix_timestamp` | `from_unixtime` |  |
| `from_unix_timestamp64_micro` |  |  |
| `from_unix_timestamp64_milli` |  |  |
| `from_unix_timestamp64_nano` |  |  |
| `from_unix_timestamp_in_joda_syntax` |  |  |
| `make_date` |  |  |
| `make_date32` |  |  |
| `make_datetime` |  |  |
| `make_datetime64` |  |  |
| `month_name` |  |  |
| `now` |  |  |
| `now64` |  |  |
| `now_in_block` |  |  |
| `subtract_days` |  |  |
| `subtract_hours` |  |  |
| `subtract_interval` |  |  |
| `subtract_microseconds` |  |  |
| `subtract_milliseconds` |  |  |
| `subtract_minutes` |  |  |
| `subtract_months` |  |  |
| `subtract_nanoseconds` |  |  |
| `subtract_quarters` |  |  |
| `subtract_seconds` |  |  |
| `subtract_tuple_of_intervals` |  |  |
| `subtract_weeks` |  |  |
| `subtract_years` |  |  |
| `time_diff` |  |  |
| `time_slot` |  |  |
| `time_slots` |  |  |
| `timezone` |  |  |
| `timezone_of` |  |  |
| `timezone_offset` |  |  |
| `toWeekOfWeekYear` |  |  |
| `toWeekYear` |  |  |
| `to_YYYYMM` |  |  |
| `to_YYYYMMDD` |  |  |
| `to_YYYYMMDDhhmmss` |  |  |
| `to_date_time_components` |  |  |
| `to_day_of_month` | `day`, `day_of_month` |  |
| `to_day_of_week` | `day_of_week` |  |
| `to_day_of_year` | `day_of_year` |  |
| `to_hour` | `hour` |  |
| `to_interval_day` |  |  |
| `to_interval_hour` |  |  |
| `to_interval_microsecond` |  |  |
| `to_interval_millisecond` |  |  |
| `to_interval_minute` |  |  |
| `to_interval_month` |  |  |
| `to_interval_nanosecond` |  |  |
| `to_interval_quarter` |  |  |
| `to_interval_second` |  |  |
| `to_interval_week` |  |  |
| `to_interval_year` |  |  |
| `to_iso_week` |  |  |
| `to_iso_year` |  |  |
| `to_last_day_of_month` | `last_day` |  |
| `to_minute` | `minute` |  |
| `to_modified_julian_day` |  |  |
| `to_modified_julian_day_or_null` |  |  |
| `to_monday` |  |  |
| `to_month` | `month` |  |
| `to_quarter` | `quarter` |  |
| `to_relative_day_num` |  |  |
| `to_relative_hour_num` |  |  |
| `to_relative_minute_num` |  |  |
| `to_relative_month_num` |  |  |
| `to_relative_quarter_num` |  |  |
| `to_relative_second_num` |  |  |
| `to_relative_subsecond_num` |  |  |
| `to_relative_week_num` |  |  |
| `to_relative_year_num` |  |  |
| `to_second` | `second` |  |
| `to_start_of_day` |  |  |
| `to_start_of_fifteen_minutes` |  |  |
| `to_start_of_five_minutes` |  |  |
| `to_start_of_hour` |  |  |
| `to_start_of_interval` |  |  |
| `to_start_of_iso_year` |  |  |
| `to_start_of_microsecond` |  |  |
| `to_start_of_millisecond` |  |  |
| `to_start_of_minute` |  |  |
| `to_start_of_month` |  |  |
| `to_start_of_nanosecond` |  |  |
| `to_start_of_quarter` |  |  |
| `to_start_of_second` |  |  |
| `to_start_of_ten_minutes` |  |  |
| `to_start_of_week` |  |  |
| `to_start_of_year` |  |  |
| `to_time` |  | 🟢 Proton-specific |
| `to_timezone` |  |  |
| `to_unix_timestamp` |  |  |
| `to_unix_timestamp64_micro` |  |  |
| `to_unix_timestamp64_milli` |  |  |
| `to_unix_timestamp64_nano` |  |  |
| `to_week` | `week` |  |
| `to_year` | `year` |  |
| `to_year_week` | `yearweek` |  |
| `today` |  |  |
| `uptime` |  |  |
| `utc_timestamp` |  |  |
| `yesterday` |  |  |

### String
| Function | Aliases | Notes |
|----------|---------|-------|
| `alpha_tokens` |  |  |
| `append_trailing_char_if_absent` |  |  |
| `ascii` |  |  |
| `bar` |  |  |
| `basename` |  |  |
| `byte_size` |  |  |
| `char` |  |  |
| `concat` |  |  |
| `concat_assume_injective` |  |  |
| `convert_charset` |  |  |
| `decode_xml_component` |  |  |
| `encode_xml_component` |  |  |
| `ends_with` |  |  |
| `format` |  |  |
| `format_readable_decimal_size` |  |  |
| `format_readable_quantity` |  |  |
| `format_readable_size` |  |  |
| `format_readable_time_delta` |  |  |
| `is_valid_utf8` |  |  |
| `length` |  |  |
| `length_utf8` | `char_length`, `character_length` |  |
| `lower` |  |  |
| `lower_utf8` |  |  |
| `repeat` |  |  |
| `reverse` |  |  |
| `reverse_dns_query` |  |  |
| `reverse_utf8` |  |  |
| `split_by_char` |  |  |
| `split_by_non_alpha` |  |  |
| `split_by_regexp` |  |  |
| `split_by_string` |  |  |
| `split_by_whitespace` |  |  |
| `starts_with` |  |  |
| `to_valid_utf8` |  |  |
| `trim_both` |  |  |
| `trim_left` |  |  |
| `trim_right` |  |  |
| `upper` |  |  |
| `upper_utf8` |  |  |
| `visible_width` |  |  |

### String search & replace
| Function | Aliases | Notes |
|----------|---------|-------|
| `count_matches` |  |  |
| `count_matches_case_insensitive` |  |  |
| `count_substrings` |  |  |
| `count_substrings_case_insensitive` |  |  |
| `count_substrings_case_insensitive_utf8` |  |  |
| `extract` |  |  |
| `extract_all` |  |  |
| `extract_groups` |  |  |
| `extract_key_value_pairs` |  |  |
| `extract_key_value_pairs_with_escaping` |  |  |
| `extract_text_from_html` |  |  |
| `grok` |  | 🟢 Proton-specific |
| `has_token` |  |  |
| `has_token_case_insensitive` |  |  |
| `ilike` |  |  |
| `like` |  |  |
| `match` |  |  |
| `meili_match` |  | 🟢 Proton-specific |
| `multi_fuzzy_match_all_indices` |  |  |
| `multi_fuzzy_match_any` |  |  |
| `multi_fuzzy_match_any_index` |  |  |
| `multi_match_all_indices` |  |  |
| `multi_match_any` |  |  |
| `multi_match_any_index` |  |  |
| `multi_search_all_positions` |  |  |
| `multi_search_all_positions_case_insensitive` |  |  |
| `multi_search_all_positions_case_insensitive_utf8` |  |  |
| `multi_search_all_positions_utf8` |  |  |
| `multi_search_any` |  |  |
| `multi_search_any_case_insensitive` |  |  |
| `multi_search_any_case_insensitive_utf8` |  |  |
| `multi_search_any_utf8` |  |  |
| `multi_search_first_index` |  |  |
| `multi_search_first_index_case_insensitive` |  |  |
| `multi_search_first_index_case_insensitive_utf8` |  |  |
| `multi_search_first_index_utf8` |  |  |
| `multi_search_first_position` |  |  |
| `multi_search_first_position_case_insensitive` |  |  |
| `multi_search_first_position_case_insensitive_utf8` |  |  |
| `multi_search_first_position_utf8` |  |  |
| `ngram_distance` |  |  |
| `ngram_distance_case_insensitive` |  |  |
| `ngram_distance_case_insensitive_utf8` |  |  |
| `ngram_distance_utf8` |  |  |
| `ngram_search` |  |  |
| `ngram_search_case_insensitive` |  |  |
| `ngram_search_case_insensitive_utf8` |  |  |
| `ngram_search_utf8` |  |  |
| `not_ilike` |  |  |
| `not_like` |  |  |
| `position` |  |  |
| `position_case_insensitive` |  |  |
| `position_case_insensitive_utf8` |  |  |
| `position_utf8` |  |  |
| `regexp_extract` |  |  |
| `regexp_quote_meta` |  |  |
| `replace_all` |  |  |
| `replace_one` |  |  |
| `replace_regexp_all` |  |  |
| `replace_regexp_one` |  |  |
| `translate` |  |  |
| `translate_utf8` |  |  |

### Text & NLP
| Function | Aliases | Notes |
|----------|---------|-------|
| `detect_charset` |  |  |
| `detect_language` |  |  |
| `detect_language_mixed` |  |  |
| `detect_language_unknown` |  |  |
| `detect_programming_language` |  |  |
| `detect_tonality` |  |  |
| `lemmatize` |  |  |
| `normalize_utf8_nfc` |  |  |
| `normalize_utf8_nfd` |  |  |
| `normalize_utf8_nfkc` |  |  |
| `normalize_utf8_nfkd` |  |  |
| `stem` |  |  |
| `synonyms` |  |  |

### Encoding & hashing
| Function | Aliases | Notes |
|----------|---------|-------|
| `base58_decode` |  |  |
| `base58_encode` |  |  |
| `base64_decode` | `from_base64` |  |
| `base64_encode` | `to_base64` |  |
| `blake3` |  |  |
| `city_hash64` |  |  |
| `crc32` |  |  |
| `crc32_ieee` |  |  |
| `crc64` |  |  |
| `farm_fingerprint64` |  |  |
| `farm_hash64` |  |  |
| `gcc_murmur_hash` |  |  |
| `half_md5` |  |  |
| `hashid` |  |  |
| `hex` |  |  |
| `hive_hash` |  |  |
| `int_hash32` |  |  |
| `int_hash64` |  |  |
| `java_hash` |  |  |
| `java_hash_utf16_le` |  |  |
| `jump_consistent_hash` |  |  |
| `kostik_consistent_hash` | `yandex_consistent_hash` |  |
| `md4` |  |  |
| `md5` |  |  |
| `metro_hash64` |  |  |
| `morton_decode` |  |  |
| `morton_encode` |  |  |
| `murmur_hash2_32` |  |  |
| `murmur_hash2_64` |  |  |
| `murmur_hash3_128` |  |  |
| `murmur_hash3_32` |  |  |
| `murmur_hash3_64` |  |  |
| `ngram_min_hash` |  |  |
| `ngram_min_hash_arg` |  |  |
| `ngram_min_hash_arg_case_insensitive` |  |  |
| `ngram_min_hash_arg_case_insensitive_utf8` |  |  |
| `ngram_min_hash_arg_utf8` |  |  |
| `ngram_min_hash_case_insensitive` |  |  |
| `ngram_min_hash_case_insensitive_utf8` |  |  |
| `ngram_min_hash_utf8` |  |  |
| `ngram_sim_hash` |  |  |
| `ngram_sim_hash_case_insensitive` |  |  |
| `ngram_sim_hash_case_insensitive_utf8` |  |  |
| `ngram_sim_hash_utf8` |  |  |
| `sha1` |  |  |
| `sha224` |  |  |
| `sha256` |  |  |
| `sha384` |  |  |
| `sha512` |  |  |
| `sip_hash128` |  |  |
| `sip_hash64` |  |  |
| `try_base58_decode` |  |  |
| `try_base64_decode` |  |  |
| `unhex` |  |  |
| `url_hash` |  |  |
| `weak_hash32` |  |  |
| `word_shingle_min_hash` |  |  |
| `word_shingle_min_hash_arg` |  |  |
| `word_shingle_min_hash_arg_case_insensitive` |  |  |
| `word_shingle_min_hash_arg_case_insensitive_utf8` |  |  |
| `word_shingle_min_hash_arg_utf8` |  |  |
| `word_shingle_min_hash_case_insensitive` |  |  |
| `word_shingle_min_hash_case_insensitive_utf8` |  |  |
| `word_shingle_min_hash_utf8` |  |  |
| `word_shingle_sim_hash` |  |  |
| `word_shingle_sim_hash_case_insensitive` |  |  |
| `word_shingle_sim_hash_case_insensitive_utf8` |  |  |
| `word_shingle_sim_hash_utf8` |  |  |
| `wy_hash64` |  |  |
| `xx_hash32` |  |  |
| `xx_hash64` |  |  |
| `xxh3` |  |  |

### Array
| Function | Aliases | Notes |
|----------|---------|-------|
| `array_all` |  |  |
| `array_auc` |  |  |
| `array_avg` |  |  |
| `array_cast` |  |  |
| `array_compact` |  |  |
| `array_concat` |  |  |
| `array_count` |  |  |
| `array_cum_sum` |  |  |
| `array_cum_sum_non_negative` |  |  |
| `array_difference` |  |  |
| `array_distinct` |  |  |
| `array_element` |  |  |
| `array_enumerate` |  |  |
| `array_enumerate_dense` |  |  |
| `array_enumerate_dense_ranked` |  |  |
| `array_enumerate_uniq` |  |  |
| `array_enumerate_uniq_ranked` |  |  |
| `array_exists` |  |  |
| `array_fill` |  |  |
| `array_filter` |  |  |
| `array_first` |  |  |
| `array_first_index` |  |  |
| `array_first_or_null` |  |  |
| `array_flatten` | `flatten` |  |
| `array_fold` |  |  |
| `array_intersect` |  |  |
| `array_jaccard_index` |  |  |
| `array_join` |  |  |
| `array_last` |  |  |
| `array_last_index` |  |  |
| `array_last_or_null` |  |  |
| `array_map` |  |  |
| `array_max` |  |  |
| `array_min` |  |  |
| `array_partial_reverse_sort` |  |  |
| `array_partial_sort` |  |  |
| `array_pop_back` |  |  |
| `array_pop_front` |  |  |
| `array_product` |  |  |
| `array_push_back` |  |  |
| `array_push_front` |  |  |
| `array_reduce` |  |  |
| `array_reduce_in_ranges` |  |  |
| `array_resize` |  |  |
| `array_reverse` |  |  |
| `array_reverse_fill` |  |  |
| `array_reverse_sort` |  |  |
| `array_reverse_split` |  |  |
| `array_slice` |  |  |
| `array_sort` |  |  |
| `array_split` |  |  |
| `array_string_concat` |  |  |
| `array_sum` |  |  |
| `array_uniq` |  |  |
| `array_with_constant` |  |  |
| `array_zip` |  |  |
| `cosine_distance` |  |  |
| `count_equal` |  |  |
| `dot_product` |  |  |
| `empty_array_to_single` |  |  |
| `has` |  |  |
| `has_all` |  |  |
| `has_any` |  |  |
| `has_substr` |  |  |
| `index_of` |  |  |
| `l1_distance` |  |  |
| `l1_norm` |  |  |
| `l2_distance` |  |  |
| `l2_norm` |  |  |
| `l2_squared_distance` |  |  |
| `l2_squared_norm` |  |  |
| `linf_distance` |  |  |
| `linf_norm` |  |  |
| `lp_distance` |  |  |
| `lp_norm` |  |  |
| `range` |  |  |
| `replicate` |  |  |
| `validate_nested_array_sizes` |  |  |

### Map
| Function | Aliases | Notes |
|----------|---------|-------|
| `map_all` |  |  |
| `map_apply` |  |  |
| `map_cast` |  |  |
| `map_concat` |  |  |
| `map_contains` |  |  |
| `map_contains_key_like` |  |  |
| `map_exists` |  |  |
| `map_extract_key_like` |  |  |
| `map_filter` |  |  |
| `map_from_arrays` |  |  |
| `map_keys` |  |  |
| `map_partial_reverse_sort` |  |  |
| `map_partial_sort` |  |  |
| `map_populate_series` |  |  |
| `map_reverse_sort` |  |  |
| `map_sort` |  |  |
| `map_update` |  |  |
| `map_values` |  |  |

### Tuple
| Function | Aliases | Notes |
|----------|---------|-------|
| `flatten_tuple` |  |  |
| `tuple_cast` |  |  |
| `tuple_divide_by_number` |  |  |
| `tuple_element` |  |  |
| `tuple_hamming_distance` |  |  |
| `tuple_minus` |  |  |
| `tuple_multiply_by_number` |  |  |
| `tuple_negate` |  |  |
| `tuple_plus` |  |  |
| `tuple_to_name_value_pairs` |  |  |

### JSON
| Function | Aliases | Notes |
|----------|---------|-------|
| `json_all_paths` |  |  |
| `json_all_paths_with_types` |  |  |
| `json_array_length` |  |  |
| `json_dynamic_paths` |  |  |
| `json_dynamic_paths_with_types` |  |  |
| `json_encode` |  | 🟢 Proton-specific |
| `json_merge_patch` |  |  |
| `json_shared_data_paths` |  |  |
| `json_shared_data_paths_with_types` |  |  |
| `simple_json_extract_bool` | `visit_param_extract_bool` |  |
| `simple_json_extract_float` | `visit_param_extract_float` |  |
| `simple_json_extract_int` | `visit_param_extract_int` |  |
| `simple_json_extract_raw` | `visit_param_extract_raw` |  |
| `simple_json_extract_string` | `visit_param_extract_string` |  |
| `simple_json_extract_uint` | `visit_param_extract_uint` |  |
| `simple_json_has` | `visit_param_has` |  |

### IP address
| Function | Aliases | Notes |
|----------|---------|-------|
| `cut_ipv6` |  |  |
| `ipv4_cidr_to_range` |  |  |
| `ipv4_num_to_string` |  |  |
| `ipv4_num_to_string_class_c` |  |  |
| `ipv4_to_ipv6` |  |  |
| `ipv6_cidr_to_range` |  |  |
| `ipv6_num_to_string` |  |  |
| `is_ip_address_in_range` |  |  |
| `is_ipv4_string` |  |  |
| `is_ipv6_string` |  |  |
| `mac_num_to_string` |  |  |
| `mac_string_to_num` |  |  |
| `mac_string_to_oui` |  |  |

### UUID
| Function | Aliases | Notes |
|----------|---------|-------|
| `generate_ulid` |  |  |
| `generate_uuidv7` |  |  |
| `generate_uuidv7_non_monotonic` |  |  |
| `generate_uuidv7_thread_monotonic` |  |  |
| `server_uuid` | `node_uuid` | 🟢 alias `node_uuid` is Proton-specific |
| `ulid_string_to_datetime` |  |  |
| `uuid` |  |  |
| `uuid_num_to_string` |  |  |
| `uuid_string_to_num` |  |  |
| `uuid_to_num` |  |  |
| `uuidv7_to_datetime` |  |  |

### URL
| Function | Aliases | Notes |
|----------|---------|-------|
| `cut_fragment` |  |  |
| `cut_query_string` |  |  |
| `cut_query_string_and_fragment` |  |  |
| `cut_to_first_significant_subdomain` |  |  |
| `cut_to_first_significant_subdomain_custom` |  |  |
| `cut_to_first_significant_subdomain_custom_rfc` |  |  |
| `cut_to_first_significant_subdomain_custom_with_www` |  |  |
| `cut_to_first_significant_subdomain_custom_with_www_rfc` |  |  |
| `cut_to_first_significant_subdomain_rfc` |  |  |
| `cut_to_first_significant_subdomain_with_www` |  |  |
| `cut_to_first_significant_subdomain_with_www_rfc` |  |  |
| `cut_url_parameter` |  |  |
| `cut_www` |  |  |
| `decode_url_component` |  |  |
| `decode_url_form_component` |  |  |
| `domain` |  |  |
| `domain_rfc` |  |  |
| `domain_without_www` |  |  |
| `domain_without_www_rfc` |  |  |
| `encode_url_component` |  |  |
| `encode_url_form_component` |  |  |
| `extract_url_parameter` |  |  |
| `extract_url_parameter_names` |  |  |
| `extract_url_parameters` |  |  |
| `first_significant_subdomain` |  |  |
| `first_significant_subdomain_custom` |  |  |
| `first_significant_subdomain_custom_rfc` |  |  |
| `first_significant_subdomain_rfc` |  |  |
| `fragment` |  |  |
| `netloc` |  |  |
| `path` |  |  |
| `path_full` |  |  |
| `port` |  |  |
| `port_rfc` |  |  |
| `protocol` |  |  |
| `query_string` |  |  |
| `query_string_and_fragment` |  |  |
| `top_level_domain` |  |  |
| `top_level_domain_rfc` |  |  |
| `url_hierarchy` |  |  |
| `url_path_hierarchy` |  |  |

### Random
| Function | Aliases | Notes |
|----------|---------|-------|
| `fuzz_bits` |  |  |
| `get_fuzzer_data` |  |  |
| `rand` |  |  |
| `rand64` |  |  |
| `rand_canonical` |  |  |
| `rand_constant` |  |  |
| `random_fixed_string` |  |  |
| `random_in_type` |  |  |
| `random_printable_ascii` |  |  |
| `random_string` |  |  |
| `random_string_utf8` |  |  |

### Bit & bitmap
| Function | Aliases | Notes |
|----------|---------|-------|
| `__bit_bool_mask_and` |  |  |
| `__bit_bool_mask_or` |  |  |
| `__bit_swap_last_two` |  |  |
| `__bit_wrapper_func` |  |  |
| `bin` |  |  |
| `bit_and` |  |  |
| `bit_count` |  |  |
| `bit_hamming_distance` |  |  |
| `bit_not` |  |  |
| `bit_or` |  |  |
| `bit_positions_to_array` |  |  |
| `bit_rotate_left` |  |  |
| `bit_rotate_right` |  |  |
| `bit_shift_left` |  |  |
| `bit_shift_right` |  |  |
| `bit_slice` |  |  |
| `bit_test` |  |  |
| `bit_test_all` |  |  |
| `bit_test_any` |  |  |
| `bit_xor` |  |  |
| `bitmap_and` |  |  |
| `bitmap_and_cardinality` |  |  |
| `bitmap_andnot` |  |  |
| `bitmap_andnot_cardinality` |  |  |
| `bitmap_build` |  |  |
| `bitmap_cardinality` |  |  |
| `bitmap_contains` |  |  |
| `bitmap_has_all` |  |  |
| `bitmap_has_any` |  |  |
| `bitmap_max` |  |  |
| `bitmap_min` |  |  |
| `bitmap_or` |  |  |
| `bitmap_or_cardinality` |  |  |
| `bitmap_subset_in_range` |  |  |
| `bitmap_subset_limit` |  |  |
| `bitmap_to_array` |  |  |
| `bitmap_transform` |  |  |
| `bitmap_xor` |  |  |
| `bitmap_xor_cardinality` |  |  |
| `bitmask_to_array` |  |  |
| `bitmask_to_list` |  |  |
| `sub_bitmap` |  |  |
| `unbin` |  |  |

### Geo & geospatial
| Function | Aliases | Notes |
|----------|---------|-------|
| `geo_to_h3` |  |  |
| `geo_to_s2` |  |  |
| `geohash_decode` |  |  |
| `geohash_encode` |  |  |
| `geohashes_in_box` |  |  |
| `h3_cell_area_m2` |  |  |
| `h3_cell_area_rads2` |  |  |
| `h3_distance` |  |  |
| `h3_edge_angle` |  |  |
| `h3_edge_length_km` |  |  |
| `h3_edge_length_m` |  |  |
| `h3_exact_edge_length_km` |  |  |
| `h3_exact_edge_length_m` |  |  |
| `h3_exact_edge_length_rads` |  |  |
| `h3_get_base_cell` |  |  |
| `h3_get_destination_index_from_unidirectional_edge` |  |  |
| `h3_get_faces` |  |  |
| `h3_get_indexes_from_unidirectional_edge` |  |  |
| `h3_get_origin_index_from_unidirectional_edge` |  |  |
| `h3_get_pentagon_indexes` |  |  |
| `h3_get_res0_indexes` |  |  |
| `h3_get_resolution` |  |  |
| `h3_get_unidirectional_edge` |  |  |
| `h3_get_unidirectional_edge_boundary` |  |  |
| `h3_get_unidirectional_edges_from_hexagon` |  |  |
| `h3_hex_area_km2` |  |  |
| `h3_hex_area_m2` |  |  |
| `h3_hex_ring` |  |  |
| `h3_indexes_are_neighbors` |  |  |
| `h3_is_pentagon` |  |  |
| `h3_is_res_class_iii` |  |  |
| `h3_is_valid` |  |  |
| `h3_line` |  |  |
| `h3_num_hexagons` |  |  |
| `h3_point_dist_km` |  |  |
| `h3_point_dist_m` |  |  |
| `h3_point_dist_rads` |  |  |
| `h3_to_center_child` |  |  |
| `h3_to_children` |  |  |
| `h3_to_geo` |  |  |
| `h3_to_geo_boundary` |  |  |
| `h3_to_parent` |  |  |
| `h3_to_string` |  |  |
| `h3_unidirectional_edge_is_valid` |  |  |
| `h3k_ring` |  |  |
| `point_in_ellipses` |  |  |
| `point_in_polygon` |  |  |
| `polygon_area_cartesian` |  |  |
| `polygon_area_spherical` |  |  |
| `polygon_convex_hull_cartesian` |  |  |
| `polygon_perimeter_cartesian` |  |  |
| `polygon_perimeter_spherical` |  |  |
| `polygons_distance_cartesian` |  |  |
| `polygons_distance_spherical` |  |  |
| `polygons_equals_cartesian` |  |  |
| `polygons_intersection_cartesian` |  |  |
| `polygons_intersection_spherical` |  |  |
| `polygons_sym_difference_cartesian` |  |  |
| `polygons_sym_difference_spherical` |  |  |
| `polygons_union_cartesian` |  |  |
| `polygons_union_spherical` |  |  |
| `polygons_within_cartesian` |  |  |
| `polygons_within_spherical` |  |  |
| `read_wkt_multi_polygon` |  |  |
| `read_wkt_point` |  |  |
| `read_wkt_polygon` |  |  |
| `read_wkt_ring` |  |  |
| `s2_cap_contains` |  |  |
| `s2_cap_union` |  |  |
| `s2_cells_intersect` |  |  |
| `s2_get_neighbors` |  |  |
| `s2_rect_add` |  |  |
| `s2_rect_contains` |  |  |
| `s2_rect_intersection` |  |  |
| `s2_rect_union` |  |  |
| `s2_to_geo` |  |  |
| `string_to_h3` |  |  |
| `svg` |  |  |
| `wkt` |  |  |

### Nullable & null handling
| Function | Aliases | Notes |
|----------|---------|-------|
| `assume_not_null` |  |  |
| `is_not_null` |  |  |
| `is_null` |  |  |
| `is_nullable` |  |  |
| `is_zero_or_null` |  |  |
| `to_nullable` |  |  |

### Encryption
| Function | Aliases | Notes |
|----------|---------|-------|
| `aes_decrypt_mysql` |  |  |
| `aes_encrypt_mysql` |  |  |
| `decrypt` |  |  |
| `encrypt` |  |  |
| `try_decrypt` |  |  |

### Dictionary & external
| Function | Aliases | Notes |
|----------|---------|-------|
| `dict_get_children` |  |  |
| `dict_get_date` |  |  |
| `dict_get_date_or_default` |  |  |
| `dict_get_datetime` |  |  |
| `dict_get_datetime_or_default` |  |  |
| `dict_get_decimal128` |  |  |
| `dict_get_decimal128_or_default` |  |  |
| `dict_get_decimal32` |  |  |
| `dict_get_decimal32_or_default` |  |  |
| `dict_get_decimal64` |  |  |
| `dict_get_decimal64_or_default` |  |  |
| `dict_get_descendants` |  |  |
| `dict_get_float32` |  |  |
| `dict_get_float32_or_default` |  |  |
| `dict_get_float64` |  |  |
| `dict_get_float64_or_default` |  |  |
| `dict_get_hierarchy` |  |  |
| `dict_get_int16` |  |  |
| `dict_get_int16_or_default` |  |  |
| `dict_get_int32` |  |  |
| `dict_get_int32_or_default` |  |  |
| `dict_get_int64` |  |  |
| `dict_get_int64_or_default` |  |  |
| `dict_get_int8` |  |  |
| `dict_get_int8_or_default` |  |  |
| `dict_get_ipv4` |  |  |
| `dict_get_ipv4_or_default` |  |  |
| `dict_get_ipv6` |  |  |
| `dict_get_ipv6_or_default` |  |  |
| `dict_get_or_null` |  |  |
| `dict_get_string` |  |  |
| `dict_get_string_or_default` |  |  |
| `dict_get_uint16` |  |  |
| `dict_get_uint16_or_default` |  |  |
| `dict_get_uint32` |  |  |
| `dict_get_uint32_or_default` |  |  |
| `dict_get_uint64` |  |  |
| `dict_get_uint64_or_default` |  |  |
| `dict_get_uint8` |  |  |
| `dict_get_uint8_or_default` |  |  |
| `dict_get_uuid` |  |  |
| `dict_get_uuid_or_default` |  |  |
| `dict_has` |  |  |
| `dict_is_in` |  |  |
| `region_hierarchy` |  |  |
| `region_in` |  |  |
| `region_to_area` |  |  |
| `region_to_city` |  |  |
| `region_to_continent` |  |  |
| `region_to_country` |  |  |
| `region_to_district` |  |  |
| `region_to_name` |  |  |
| `region_to_population` |  |  |
| `region_to_top_continent` |  |  |

### Machine learning & stats
| Function | Aliases | Notes |
|----------|---------|-------|
| `eval_ml_method` |  |  |
| `finalize_aggregation` |  |  |
| `initialize_aggregation` |  |  |
| `min_sample_size_continous` |  |  |
| `min_sample_size_conversion` |  |  |
| `proportions_ztest` |  |  |
| `running_accumulate` |  |  |
| `running_concurrency` |  |  |
| `sigmoid` |  |  |
| `uniq_theta_intersect` |  |  |
| `uniq_theta_not` |  |  |
| `uniq_theta_union` |  |  |

### Streaming & windowing
| Function | Aliases | Notes |
|----------|---------|-------|
| `__streaming_neighbor` |  | 🟢 Proton-specific |
| `__streaming_now` |  | 🟢 Proton-specific |
| `__streaming_now64` |  | 🟢 Proton-specific |
| `__streaming_row_number` |  | 🟢 Proton-specific |
| `earliest_timestamp` | `earliest_ts` | 🟢 Proton-specific |
| `emit_version` |  | 🟢 Proton-specific |
| `lag` |  | 🟢 Proton-specific |
| `lag_behind` |  | 🟢 Proton-specific |
| `lags` |  | 🟢 Proton-specific |
| `neighbor` |  | 🟢 Proton-specific |
| `running_difference` |  |  |
| `running_difference_starting_with_first_value` |  |  |

### Introspection & system
| Function | Aliases | Notes |
|----------|---------|-------|
| `__get_scalar` |  |  |
| `_shard_count` |  |  |
| `_shard_num` |  |  |
| `address_to_line` |  |  |
| `address_to_line_with_inlines` |  |  |
| `address_to_symbol` |  |  |
| `block_number` |  |  |
| `block_serialized_size` |  |  |
| `block_size` |  |  |
| `build_id` |  |  |
| `connection_id` |  |  |
| `current_database` | `database` |  |
| `current_profiles` |  |  |
| `current_user` |  |  |
| `default_profiles` |  |  |
| `default_value_of_argument_type` |  |  |
| `default_value_of_type_name` |  |  |
| `demangle` |  |  |
| `display_name` |  |  |
| `dump_column_structure` |  |  |
| `dynamicElement` |  |  |
| `dynamic_type` |  |  |
| `edition` |  |  |
| `enabled_profiles` |  |  |
| `error_code_to_name` |  |  |
| `file` |  |  |
| `filesystem_available` |  |  |
| `filesystem_capacity` |  |  |
| `filesystem_unreserved` |  |  |
| `fqdn` |  |  |
| `full_host_name` |  |  |
| `get_macro` |  |  |
| `get_os_kernel_version` |  |  |
| `get_server_port` |  |  |
| `get_setting` |  |  |
| `get_size_of_enum_type` |  |  |
| `get_type_serialization_streams` |  |  |
| `global_variable` |  |  |
| `has_column_in_table` |  |  |
| `has_thread_fuzzer` |  |  |
| `hostname` |  |  |
| `identity` |  |  |
| `ignore` |  |  |
| `index_hint` |  |  |
| `initial_query_id` |  |  |
| `is_constant` |  |  |
| `is_dynamic_element_in_shared_data` |  |  |
| `log_trace` |  |  |
| `low_cardinality_indices` |  |  |
| `low_cardinality_keys` |  |  |
| `materialize` |  |  |
| `monotonic` |  |  |
| `node_epoch` |  | 🟢 Proton-specific |
| `node_id` |  | 🟢 Proton-specific |
| `partition_id` |  |  |
| `python_status` |  | 🟢 Proton-specific |
| `query_id` |  |  |
| `revision` |  |  |
| `row_number_in_block` |  |  |
| `shard_count` |  |  |
| `shard_num` |  |  |
| `tcp_port` |  |  |
| `throw_if` |  |  |
| `tid` |  |  |
| `trap` |  |  |
| `variant_element` |  |  |
| `variant_type` |  |  |
| `version` |  |  |
