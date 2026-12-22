#!/usr/bin/env bash
# Tags: no-fasttest

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

USER_FILES_PATH=$(${CLICKHOUSE_CLIENT} --query "select _path,_file from file('nonexist.txt', 'CSV', 'val1 string')" 2>&1 | grep Exception | awk '{gsub("/user_files/nonexist.txt","",$9); print $9}')

cp "$CURDIR"/format_schemas/03252_recursive_type.proto $USER_FILES_PATH/format_schemas/

$CLICKHOUSE_CLIENT -q "DESCRIBE STREAM file('nonexist', 'Protobuf') FORMAT Vertical SETTINGS format_schema='03252_recursive_type:Struct', input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference=0" 2>&1 | grep -c BAD_ARGUMENTS
$CLICKHOUSE_CLIENT -q "DESCRIBE STREAM file('nonexist', 'Protobuf') FORMAT Vertical SETTINGS format_schema='03252_recursive_type:Struct', input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference=1"
