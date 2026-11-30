#!/bin/sh
set -eu

if ! getent group cotilla >/dev/null 2>&1; then
	if command -v groupadd >/dev/null 2>&1; then
		groupadd -r cotilla
	elif command -v addgroup >/dev/null 2>&1; then
		addgroup -S cotilla
	fi
fi

if ! getent passwd cotilla >/dev/null 2>&1; then
	nologin="/sbin/nologin"
	[ -x /usr/sbin/nologin ] && nologin="/usr/sbin/nologin"
	if command -v useradd >/dev/null 2>&1; then
		useradd -r -g cotilla -d /var/cotilla -s "${nologin}" -c "Cotilla server" cotilla
	elif command -v adduser >/dev/null 2>&1; then
		adduser -S -D -H -h /var/cotilla -s "${nologin}" -G cotilla -g "Cotilla server" cotilla
	fi
fi
