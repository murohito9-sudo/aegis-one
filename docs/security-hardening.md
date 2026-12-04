# Dashboard security baseline

This document records the implemented access boundary for the local AEGIS-ONE
Python dashboard. It does not authorize or enable exchange execution.

## Default access policy

- HTTP and WebSocket clients must originate from a literal loopback IP address.
- Requests from non-loopback clients are rejected when no operator password is
  configured.
- The dashboard should bind to 127.0.0.1; do not expose its HTTP port to a
  public or shared network.
- For remote administration, use an SSH tunnel so the browser connects to the
  server's loopback listener.

## Optional operator password

Set AEGIS_DASHBOARD_PASSWORD in the process environment or a protected secret
manager. Use a randomly generated password with at least 20 characters.
The HTTP Basic username is aegis. The password is read at app initialization,
never embedded in HTML, and never written to logs.

A non-loopback client is accepted only over HTTPS and only after successful
Basic authentication. Do not send Basic credentials over plain HTTP. If using
a reverse proxy, terminate TLS there, restrict the origin so it is reachable
only through that proxy, and configure trusted proxy handling deliberately.

Example local SSH tunnel (run from the administrator's workstation):

    ssh -L 8787:127.0.0.1:8787 user@your-server

Then open http://127.0.0.1:8787 locally. Keep the SSH account protected.

## Request protections

- CSRF tokens are random, expire, and are bound to the peer IP that received
  the page.
- Two-step action tokens are bound to the peer IP that requested them.
- WebSocket handshakes apply the same access policy and a separate rate limit.
- HTTP API routes retain a shared rate limit.
- Security headers prevent MIME sniffing and framing, disable referrer leakage,
  and disable unused browser permissions.
- Denied access attempts are recorded through the engine audit logger when it
  is available. Credentials and Authorization headers are never logged.

## Current limits

Loopback restriction is a network boundary, not multi-user identity management.
On a shared machine, local users may still be able to reach the console unless
a password is configured. HTTP Basic is not a substitute for TLS on a network.
A dedicated login/session system, reverse-proxy review, stronger audit-log
persistence, and an independent security review remain future hardening work.

LIVE exchange execution remains disabled at the broker factory and legacy
adapter. This document does not change that lock.
