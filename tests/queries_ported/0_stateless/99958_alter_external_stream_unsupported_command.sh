#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "DROP STREAM IF EXISTS 99958_es"
${CLICKHOUSE_CLIENT} -q "CREATE EXTERNAL STREAM 99958_es (a string) SETTINGS type='http', url='http://127.0.0.1:1/x', data_format='JSONEachRow'"

for cmd in "ADD COLUMN b string" "RENAME COLUMN a TO z"; do
    ${CLICKHOUSE_CLIENT} -q "ALTER STREAM 99958_es ${cmd}" 2>&1 | grep -o "Alter command '[^']*' is not supported by external stream.*recreate the external stream"
done

${CLICKHOUSE_CLIENT} -q "ALTER STREAM 99958_es MODIFY COMMENT 'c'"
${CLICKHOUSE_CLIENT} -q "DROP STREAM 99958_es"
