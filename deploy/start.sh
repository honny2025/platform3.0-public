#!/bin/sh
set -eu
umask 077
case "${EDGE_SERVER__TOKEN:-}" in
    *[!0-9a-f]*|'') echo 'EDGE_SERVER__TOKEN must be 64 lowercase hex characters' >&2; exit 1 ;;
esac
if [ "${#EDGE_SERVER__TOKEN}" -ne 64 ]; then
    echo 'EDGE_SERVER__TOKEN must be 64 lowercase hex characters' >&2
    exit 1
fi
exec /usr/local/bin/edge-cluster-server
