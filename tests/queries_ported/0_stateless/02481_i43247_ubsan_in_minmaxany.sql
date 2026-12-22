-- https://github.com/ClickHouse/ClickHouse/issues/43247
-- Upstream (#110632) accepts MEMORY_LIMIT_EXCEEDED as an alternative code here; the local
-- test hint parser only supports a single code, so keep CANNOT_READ_ALL_DATA.
SELECT finalize_aggregation(CAST('aggregate_function(categoricalInformationValue, nullable(uint8), uint8)aggregate_function(categoricalInformationValue, nullable(uint8), uint8)',
                           'aggregate_function(min, string)')); -- { serverError CANNOT_READ_ALL_DATA }

-- Value from hex(minState('0123456789012345678901234567890123456789012345678901234567890123')). Size 63 + 1 (64)
SELECT finalize_aggregation(CAST(unhex('4000000030313233343536373839303132333435363738393031323334353637383930313233343536373839303132333435363738393031323334353637383930313233'),
                           'aggregate_function(min, string)'));
