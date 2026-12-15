#!/bin/sh
set -eu

if getent group cotilla >/dev/null 2>&1; then
	[ -f /etc/cotilla/conf.d/50-webchat.conf ] && chown root:cotilla /etc/cotilla/conf.d/50-webchat.conf && chmod 0640 /etc/cotilla/conf.d/50-webchat.conf
	if getent passwd cotilla >/dev/null 2>&1; then
		[ -d /var/cotilla/webchat ] && chown -R cotilla:cotilla /var/cotilla/webchat && chmod 0750 /var/cotilla/webchat
	fi
fi

if [ -d /run/openrc ] && command -v rc-service >/dev/null 2>&1; then
	rc-service cotilla --ifstarted restart >/dev/null 2>&1 || true
fi
