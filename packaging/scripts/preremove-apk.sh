#!/bin/sh
set -eu

if [ -d /run/openrc ] && command -v rc-service >/dev/null 2>&1; then
	rc-service cotilla stop >/dev/null 2>&1 || true
fi

if command -v rc-update >/dev/null 2>&1; then
	rc-update del cotilla default >/dev/null 2>&1 || true
fi
