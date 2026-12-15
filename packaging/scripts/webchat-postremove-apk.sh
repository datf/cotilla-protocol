#!/bin/sh
set -eu

if [ -d /run/openrc ] && command -v rc-service >/dev/null 2>&1; then
	rc-service cotilla --ifstarted restart >/dev/null 2>&1 || true
fi
