#!/usr/bin/env bash
# Schedules retrain.sh to run every night on this VM, when the shop has the
# least traffic. Run once from the repository folder:
#
#   ./retraining/install_nightly.sh          # every night at 2:00 AM (VM local time)
#   ./retraining/install_nightly.sh 3:30     # pick another time
#   ./retraining/install_nightly.sh --remove # turn it off
#
# The nightly run uses --nightly: if transactions are still coming in, it waits
# (checking every 15 min, up to 3 hours) and skips the night if it stays busy.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
LOG="$REPO_DIR/retraining/nightly.log"
TAG="# afrimarket-nightly-retrain"

current="$(crontab -l 2>/dev/null | grep -v "$TAG" || true)"

if [ "${1:-}" = "--remove" ]; then
  printf '%s\n' "$current" | sed '/^$/d' | crontab -
  echo "Nightly retraining removed."
  exit 0
fi

TIME="${1:-2:00}"
HOUR="${TIME%%:*}"; MIN="${TIME##*:}"
if ! [[ "$HOUR" =~ ^[0-9]{1,2}$ && "$MIN" =~ ^[0-9]{2}$ ]] || [ "$HOUR" -gt 23 ] || [ "$MIN" -gt 59 ]; then
  echo "Give the time as H:MM, for example 2:00 or 3:30." >&2
  exit 1
fi
HOUR=$((10#$HOUR)); MIN=$((10#$MIN))

# cron has a minimal PATH, so pass the one that can find docker.
line="$MIN $HOUR * * * cd \"$REPO_DIR\" && PATH=\"$PATH\" ./retraining/retrain.sh --nightly >> \"$LOG\" 2>&1 $TAG"
{ printf '%s\n' "$current" | sed '/^$/d'; echo "$line"; } | crontab -

printf 'Nightly retraining scheduled at %d:%02d (%s time on this VM).\n' "$HOUR" "$MIN" "$(date +%Z)"
echo "Log: $LOG"
echo "Check it with: crontab -l"
