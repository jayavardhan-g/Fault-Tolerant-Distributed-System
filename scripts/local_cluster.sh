#!/usr/bin/env bash
# Starts a 3-node cluster on this machine only.
# Nodes 2 and 3 run in the background; node 1 gives you the interactive shell.
# Typing `exit` (or Ctrl-C) shuts all three down.
#
# It writes its own data/local.conf with three loopback nodes, so your real
# cluster.conf can stay pointed at the other laptops.
#
# Usage: ./scripts/local_cluster.sh [--fresh] [extra node flags...]
#   --fresh   wipe saved data and start from an empty log
#   anything else is passed to all three nodes, e.g. --profile wifi --debug

cd "$(dirname "$0")/.." || exit 1

BIN=./raftkv
[ -x "$BIN" ] || BIN=./raftkv.exe
if [ ! -x "$BIN" ]; then
  echo "raftkv not built yet — run ./build.sh first"
  exit 1
fi

mkdir -p data
if [ "$1" = "--fresh" ]; then
  rm -f data/*.bin data/*.log
  echo "wiped saved data"
  shift
fi

# Anything left over is passed straight to every node, e.g. --profile wifi
EXTRA="$@"

CONF=data/local.conf
cat > "$CONF" <<'EOF'
1 127.0.0.1 5001
2 127.0.0.1 5002
3 127.0.0.1 5003
EOF

"$BIN" --id 2 --config "$CONF" --data-dir data --no-shell $EXTRA >data/node2.out 2>&1 &
PID2=$!
"$BIN" --id 3 --config "$CONF" --data-dir data --no-shell $EXTRA >data/node3.out 2>&1 &
PID3=$!

trap 'kill $PID2 $PID3 2>/dev/null' EXIT

echo "nodes 2 and 3 running in the background (logs in data/)"
echo "to watch this cluster: python3 scripts/dashboard.py data/local.conf"
sleep 1
"$BIN" --id 1 --config "$CONF" --data-dir data $EXTRA
