#!/usr/bin/env bash
# Start/stop the locally compiled Proton binary for the Iceberg integration tests.
#
# Usage:
#   ./local-proton.sh start
#   ./local-proton.sh stop
#   ./local-proton.sh status
#   ./local-proton.sh restart
#   ./local-proton.sh clean
#
# Environment overrides:
#   PROTON_BIN                  compiled Proton binary
#                               (default: <repo>/build/programs/stripped/bin/proton,
#                                fallback <repo>/build/programs/proton)
#   ICEBERG_PROTON_RUNTIME_DIR  runtime data/config/log directory
#                               (default: <repo>/tmp/iceberg-proton)
#   ICEBERG_PROTON_HTTP_PORT    HTTP port (default: 3218)
#   ICEBERG_PROTON_TCP_PORT     native TCP port (default: 8463)
#   ICEBERG_TEST_MINIO_ENDPOINT host MinIO endpoint used in S3 URL mapping
#                               (default: 127.0.0.1:9001)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

if [[ -n "${PROTON_BIN:-}" ]]; then
    if [[ ! -x "${PROTON_BIN}" ]]; then
        echo "PROTON_BIN is not executable: ${PROTON_BIN}" >&2
        exit 1
    fi
elif [[ -x "${REPO_ROOT}/build/programs/stripped/bin/proton" ]]; then
    PROTON_BIN="${REPO_ROOT}/build/programs/stripped/bin/proton"
elif [[ -x "${REPO_ROOT}/build/programs/proton" ]]; then
    PROTON_BIN="${REPO_ROOT}/build/programs/proton"
else
    echo "Cannot find compiled Proton binary under ${REPO_ROOT}/build/programs." >&2
    echo "Build it first or set PROTON_BIN=/path/to/proton." >&2
    exit 1
fi

RUNTIME_ROOT="${ICEBERG_PROTON_RUNTIME_DIR:-${REPO_ROOT}/tmp/iceberg-proton}"
DATA_DIR="${RUNTIME_ROOT}/data"
CONFIG_FILE="${RUNTIME_ROOT}/config.xml"
PID_FILE="${RUNTIME_ROOT}/proton.pid"
STARTUP_LOG="${RUNTIME_ROOT}/startup.log"
LOG_DIR="${DATA_DIR}/var/log/proton-server"
LOG_FILE="${LOG_DIR}/proton-server.log"
ERROR_LOG_FILE="${LOG_DIR}/proton-server.err.log"

HTTP_PORT="${ICEBERG_PROTON_HTTP_PORT:-3218}"
TCP_PORT="${ICEBERG_PROTON_TCP_PORT:-8463}"
MINIO_ENDPOINT="${ICEBERG_TEST_MINIO_ENDPOINT:-127.0.0.1:9001}"
MINIO_ENDPOINT="${MINIO_ENDPOINT#http://}"
MINIO_ENDPOINT="${MINIO_ENDPOINT#https://}"
MINIO_ENDPOINT="${MINIO_ENDPOINT%/}"

TEMPLATE_CONFIG="${REPO_ROOT}/programs/server/embedded.xml"

read_pid() {
    if [[ -f "${PID_FILE}" ]]; then
        cat "${PID_FILE}" 2>/dev/null || true
    fi
}

is_running() {
    local pid
    pid="$(read_pid)"
    [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null
}

require_python() {
    if ! command -v python3 >/dev/null 2>&1; then
        echo "python3 is required to generate the local Proton config." >&2
        exit 1
    fi
}

generate_config() {
    require_python
    if [[ ! -f "${TEMPLATE_CONFIG}" ]]; then
        echo "Config template not found: ${TEMPLATE_CONFIG}" >&2
        exit 1
    fi
    mkdir -p "${DATA_DIR}" "${LOG_DIR}"
    python3 - "${TEMPLATE_CONFIG}" "${CONFIG_FILE}" "${DATA_DIR}" \
        "${REPO_ROOT}" "${HTTP_PORT}" "${TCP_PORT}" "${MINIO_ENDPOINT}" <<'PY'
import sys
import xml.etree.ElementTree as ET

template, output, data_dir, repo_root, http_port, tcp_port, minio_endpoint = sys.argv[1:]

tree = ET.parse(template)
root = tree.getroot()

# Move all ./proton-data paths under the runtime directory.
for elem in root.iter():
    if elem.text and "./proton-data" in elem.text:
        elem.text = elem.text.replace("./proton-data", data_dir)

grok = root.find("grok_patterns_file")
if grok is not None:
    grok.text = f"{repo_root}/programs/server/grok-patterns"

node = root.find("node")
if node is not None:
    for section, port in (("http", http_port), ("tcp", tcp_port)):
        port_elem = node.find(f"{section}/port")
        if port_elem is not None:
            port_elem.text = str(port)

# The default test user needs DDL rights for Iceberg namespace databases.
users = root.find("users")
if users is not None:
    default_user = users.find("default")
    if default_user is not None:
        for allow in list(default_user.findall("allow_databases")):
            default_user.remove(allow)
        access = default_user.find("access_management")
        if access is None:
            access = ET.SubElement(default_user, "access_management")
        access.text = "1"

# Iceberg metadata and manifest data-file paths use s3://bucket/... URIs.
# Proton maps the s3 scheme to AWS by default; storage_endpoint alone does not
# rewrite these manifest/data paths. Map s3:// to the host-published MinIO.
mappers = root.find("url_scheme_mappers")
if mappers is None:
    mappers = ET.SubElement(root, "url_scheme_mappers")
s3 = ET.SubElement(mappers, "s3")
to = ET.SubElement(s3, "to")
to.text = f"http://{minio_endpoint}/{{bucket}}"

ET.indent(tree, space="  ")
tree.write(output, encoding="UTF-8", xml_declaration=True)
PY
}

wait_ready() {
    local pid="$1"
    local i
    for i in $(seq 1 120); do
        if ! kill -0 "${pid}" 2>/dev/null; then
            echo "Proton exited before becoming ready." >&2
            tail -n 80 "${STARTUP_LOG}" >&2 2>/dev/null || true
            tail -n 80 "${ERROR_LOG_FILE}" >&2 2>/dev/null || true
            return 1
        fi
        if curl -fsS --max-time 2 \
            "http://127.0.0.1:${HTTP_PORT}/?query=SELECT%201" 2>/dev/null \
            | grep -q '^1'; then
            return 0
        fi
        sleep 0.5
    done
    echo "Timed out waiting for Proton HTTP on 127.0.0.1:${HTTP_PORT}." >&2
    tail -n 80 "${STARTUP_LOG}" >&2 2>/dev/null || true
    tail -n 80 "${ERROR_LOG_FILE}" >&2 2>/dev/null || true
    return 1
}

start() {
    if is_running; then
        echo "Proton is already running (pid $(read_pid), HTTP http://127.0.0.1:${HTTP_PORT})."
        return 0
    fi
    rm -f "${PID_FILE}"
    mkdir -p "${RUNTIME_ROOT}"
    generate_config
    : > "${STARTUP_LOG}"

    echo "Starting ${PROTON_BIN} ..."
    PROTON_WATCHDOG_ENABLE=0 "${PROTON_BIN}" server \
        --daemon \
        --pid-file="${PID_FILE}" \
        --config-file="${CONFIG_FILE}" \
        --log-file="${LOG_FILE}" \
        --errorlog-file="${ERROR_LOG_FILE}" \
        >> "${STARTUP_LOG}" 2>&1

    local pid=""
    local i
    for i in $(seq 1 300); do
        pid="$(read_pid)"
        if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
    if [[ -z "${pid}" ]] || ! kill -0 "${pid}" 2>/dev/null; then
        echo "Failed to start Proton from ${PROTON_BIN}." >&2
        tail -n 80 "${STARTUP_LOG}" >&2 2>/dev/null || true
        tail -n 80 "${ERROR_LOG_FILE}" >&2 2>/dev/null || true
        exit 1
    fi

    if ! wait_ready "${pid}"; then
        kill "${pid}" 2>/dev/null || true
        exit 1
    fi

    echo "Proton is ready:"
    echo "  pid:     ${pid}"
    echo "  binary:  ${PROTON_BIN}"
    echo "  HTTP:    http://127.0.0.1:${HTTP_PORT}"
    echo "  logs:    ${LOG_DIR}"
}

stop() {
    local pid
    pid="$(read_pid)"
    if [[ -z "${pid}" ]] || ! kill -0 "${pid}" 2>/dev/null; then
        rm -f "${PID_FILE}"
        echo "Proton is not running."
        return 0
    fi
    kill "${pid}" 2>/dev/null || true
    local i
    for i in $(seq 1 100); do
        if ! kill -0 "${pid}" 2>/dev/null; then
            break
        fi
        sleep 0.1
    done
    if kill -0 "${pid}" 2>/dev/null; then
        kill -9 "${pid}" 2>/dev/null || true
    fi
    rm -f "${PID_FILE}"
    echo "Stopped Proton (pid ${pid})."
}

status() {
    local pid
    pid="$(read_pid)"
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
        echo "Proton is running: pid=${pid}, HTTP=http://127.0.0.1:${HTTP_PORT}, binary=${PROTON_BIN}"
    else
        echo "Proton is not running."
        return 1
    fi
}

case "${1:-start}" in
    start)   start ;;
    stop)    stop ;;
    status)  status ;;
    restart) stop; start ;;
    clean)   stop; rm -rf "${RUNTIME_ROOT}" ;;
    *)
        echo "Usage: $0 {start|stop|status|restart|clean}" >&2
        exit 2
        ;;
esac