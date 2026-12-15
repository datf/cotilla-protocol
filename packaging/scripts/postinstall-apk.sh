#!/bin/sh
set -eu

if getent group cotilla >/dev/null 2>&1; then
	[ -d /etc/cotilla ] && chown root:cotilla /etc/cotilla && chmod 0750 /etc/cotilla
	[ -d /etc/cotilla/conf.d ] && chown root:cotilla /etc/cotilla/conf.d && chmod 0750 /etc/cotilla/conf.d
	[ -f /etc/cotilla/cotilla.conf ] && chown root:cotilla /etc/cotilla/cotilla.conf && chmod 0640 /etc/cotilla/cotilla.conf
	if getent passwd cotilla >/dev/null 2>&1; then
		[ -d /var/cotilla ] && chown -R cotilla:cotilla /var/cotilla && chmod 0750 /var/cotilla
		mkdir -p /var/lib/cotilla && chown cotilla:cotilla /var/lib/cotilla && chmod 0750 /var/lib/cotilla
	fi
fi

if command -v rc-update >/dev/null 2>&1; then
	rc-update add cotilla default >/dev/null 2>&1 || true
fi

if [ -d /run/openrc ] && command -v rc-service >/dev/null 2>&1; then
	rc-service cotilla --ifstarted restart >/dev/null 2>&1 || true
fi
