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

if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
	systemctl daemon-reload >/dev/null 2>&1 || true
	systemctl enable cotilla.service >/dev/null 2>&1 || true
	systemctl try-restart cotilla.service >/dev/null 2>&1 || true
fi
