# TLS test fixtures

Self-signed certificates and keys used only by the TLS tests (`src/tls.zig`,
`src/server.zig`). **Test-only: never use these keys for anything real.**

| File | Contents |
|------|----------|
| `ec_cert.pem` / `ec_key.pem` | EC P-256 (prime256v1) self-signed cert + PKCS#8 key |
| `rsa_cert.pem` / `rsa_key.pem` | RSA-2048 self-signed cert + PKCS#8 key |
| `ec2_key.pem` | A second, unrelated P-256 key (key/cert mismatch tests) |
| `ec384_cert.pem` / `ec384_key.pem` | EC P-384 pair (key/cert match check unit tests) |
| `ed25519_cert.pem` / `ed25519_key.pem` | Ed25519 pair (key/cert match check unit tests) |

All certificates: CN=localhost, SAN `DNS:localhost, IP:127.0.0.1`, valid
36500 days (~100 years) from generation, so they don't expire under the tests
(std's `Certificate.Bundle` silently drops expired certificates).

Generated with OpenSSL 3.6.4 (`/opt/homebrew/bin/openssl`), run from this
directory:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout ec_key.pem -out ec_cert.pem -days 36500 -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"

openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout rsa_key.pem -out rsa_cert.pem -days 36500 -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"

openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 -out ec2_key.pem

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:secp384r1 -nodes \
  -keyout ec384_key.pem -out ec384_cert.pem -days 36500 -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"

openssl req -x509 -newkey ed25519 -nodes \
  -keyout ed25519_key.pem -out ed25519_cert.pem -days 36500 -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
```

The `.path` tests open these by repo-relative path
(`src/testdata/tls/...`); `build.zig` pins the unit-test run step's cwd to
the build root so that works no matter where `zig build test` is invoked from.
