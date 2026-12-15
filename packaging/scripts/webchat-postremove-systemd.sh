#!/bin/sh
set -eu

if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
	systemctl try-reload-or-restart cotilla.service >/dev/null 2>&1 || true
fi
