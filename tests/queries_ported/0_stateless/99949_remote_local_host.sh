#!/usr/bin/env bash
# Tags: shard

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

PORT=${CLICKHOUSE_PORT_TCP:-8463}
ME=$(${CLICKHOUSE_CLIENT} --query "SELECT current_user()")

echo "--- loopback host on this server's port takes the local path as the current user"
${CLICKHOUSE_CLIENT} --query "SELECT dummy, current_user() = '${ME}' FROM remote('127.0.0.1:${PORT}', system, one)"

echo "--- a host resolving to a non-loopback interface of this server is local too"
${CLICKHOUSE_CLIENT} --query "SELECT dummy, current_user() = '${ME}' FROM remote('$(hostname):${PORT}', system, one)"

echo "--- another port on the same host stays remote"
${CLICKHOUSE_CLIENT} --query "SELECT dummy FROM remote('127.0.0.1:1', system, one)" 2>&1 | grep -q "NO_REMOTE_SHARD_AVAILABLE\|ALL_CONNECTION_TRIES_FAILED" && echo "remote connection failed as expected"
