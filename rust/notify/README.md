# guerite-notify

A standalone Rust port of Guerite's notification boundary. It owns event membership routing,
the event/detect text helpers used by callers, exact Pushover form encoding, exact Python-style
webhook JSON encoding, and synchronous Pushover/webhook delivery.

## Stable interface

- `NotificationSettings`: notification-only projection of the future native `Settings` type.
- `Notifier::deliver`: blocking delivery that attempts Pushover first and webhook second; one
  failure never suppresses the other.
- `Notifier::deliver_async`: moves the blocking transport to `tokio::task::spawn_blocking`, so it
  is safe to call while a current-thread Tokio runtime is active.
- `should_notify` / `route_event`: exact set membership with no implicit aliasing or wildcard.
- `host_title`, `event_message`, and `detect_message`: caller formatting helpers.
- `pushover_payload` and `webhook_payload`: parity-sensitive wire payload builders.
- `DeliveryReport`: disabled, success, HTTP-error, and redacted transport-failure outcomes.

The crate has no Docker, monitor-state, event-rate-limit, or application logging dependency.
Settings conversion, detect cooldown state, and the monitor's ordered calls remain the orchestration
layer's responsibility.

## Compatibility choices

- Pushover is a form `POST`; webhook is a JSON `POST`.
- The endpoint's path and query are retained.
- The default timeout is 30 seconds. No retries or redirects are added.
- Pushover always uses TLS even when its configured URL says `http`; webhook uses TLS only for an
  `https` URL. Explicit ports, including `:80` on a Pushover endpoint, are retained. There is no
  downgrade from an HTTPS URL.
- Only `http` and `https` endpoint schemes are accepted. Python's notifier treats any non-HTTPS
  webhook scheme as plaintext HTTP, but accepting unsupported schemes is intentionally rejected
  here as an invalid endpoint.
- Request targets preserve Python's raw `endpoint.path` plus non-empty query: literal dot segments
  and percent-encoded bytes are not normalized or decoded by URL serialization. Before DNS or
  socket I/O, unencoded spaces, controls, DEL, CR/LF, tabs, and non-ASCII request-target bytes are
  rejected; authority/Host values receive the same control checks.
- URL userinfo is rejected before DNS or socket I/O, so configured credentials can never become a
  Basic `Authorization` header. `Host` omits a port when it is the effective default and retains an
  explicitly non-default port. For forced-TLS Pushover, an explicit `:80` remains in both the
  transport destination and `Host`.
- Missing credentials/URL are disabled no-ops and emit debug records.
- Network and HTTP failures are returned and logged but are not raised to the caller.
- DNS uses the system resolver. One deadline covers the address attempts, TLS handshake, and
  socket reads and writes, with a per-address connect cap. Partial progress does not reset it.
- Delivery requires a complete final 2xx HTTP response head. Interim responses and truncated
  heads do not count as success. Response heads have a 64 KiB limit.
- Environment proxies are ignored, matching direct `http.client` behavior.
- TLS uses an explicit rustls ring `CryptoProvider`, so Cargo feature unification cannot trigger
  rustls's ambiguous process-default-provider panic. Packagers must retain the crate's `ring`
  feature (and a platform-supported ring/rustls toolchain); this crate intentionally does not
  delegate provider selection to another dependency.
- TLS uses native system roots and trusts PEM certificates from `SSL_CERT_FILE`, matching Python's
  environment-driven custom trust input. An embedder may set an explicit PEM path with
  `NotificationSettings::with_tls_ca_file`; the path is redacted in `Debug`.
- Secrets, endpoints, CA paths, payloads, response bodies, and remote reason phrases are excluded
  from `Debug` and transport error text. The numeric final HTTP status remains observable.

## Tests and verification

Tests compare form and JSON bytes against the live Python notifier with Unicode/control fixtures.
Private loopback HTTP and TLS sinks assert request targets, ports, headers, zero-byte rejection for
malformed endpoints, DNS-address fallback, timeout behavior, custom CA trust, Pushover's TLS
forcing, and async-runtime safety. The bundled 2020–2040 CA and leaf are for loopback tests only.
There is no production Pushover, webhook, proxy, or deployment credential use.

```sh
CARGO_HOME=/tmp/guerite-notify-cargo CARGO_TARGET_DIR=/tmp/guerite-notify-target \
  cargo test --locked
```

Generate the committed `Cargo.lock` once before the first `--locked` run.

## Intentional limitations

- `SSL_CERT_FILE` is parsed as PEM. Python's OpenSSL loader can accept additional file formats in
  some builds; only the PEM form used by the native Rust TLS stack is supported.
- An HTTP response can continue streaming after the status line, but the notifier does not read
  its body, matching the original code's use of `getresponse` followed by `close`. Server reason
  phrases are preserved from the raw status line.
- Monitor orchestration, filtering state, detect throttling, startup events, and notification call
  sites are outside this bounded slice and are intentionally not wired yet.
