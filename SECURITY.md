# Security Policy

## Reporting a Vulnerability

If you discover a security issue (SSRF bypass, secret/token leak, auth bypass, CSRF/DNS-rebinding issue), please open a private security advisory on GitHub instead of posting a public issue with exploit details.

## Security Model

- **Loopback-only by default:** `veloce-4k` binds to `127.0.0.1:7000` on first launch (no firewall exposure).
- **Fail-closed LAN/public mode:** Binding to `0.0.0.0` or setting a non-loopback `PUBLIC_BASE_URL` **requires** a 32+ character URL-safe `SECRET_KEY`.
- **No secret leakage:** Debrid API keys embedded in `UPSTREAM_ADDON_URLS` are masked in `/configure`, hashed into `provider_id` in `/health`, and redacted from error messages via `format_reqwest_err`.
- **DNS-rebinding & CSRF protection:** `/configure`, `/api/config`, and `/api/test-upstream` enforce a strict localhost `Host` allowlist, same-origin check, per-startup `X-Veloce-Csrf` token, and never mount permissive CORS.
- **SSRF protection:** Both HTTP clients enforce `AntiRebindResolver` (blocking private, loopback, link-local, CGNAT, IMDS, IPv4-mapped IPv6, NAT64, 6to4, and Teredo addresses) plus capped redirect policies.
- **Signed media tokens:** `/play`, `/hls`, and `/sub` routes use domain-separated HMAC-SHA256 expiring tokens scoped by route kind.
