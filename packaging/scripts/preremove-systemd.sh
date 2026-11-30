#!/bin/sh
set -eu

# On DEB ($1 = "upgrade") or RPM ($1 >= 1), keep service enabled across upgrades.
case "${1:-remove}" in
	upgrade|deconfigure|failed-upgrade)
		exit 0
		;;
	[1-9]*)
		exit 0
		;;
esac

if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
	systemctl --no-reload disable --now cotilla.service >/dev/null 2>&1 || true
fi
