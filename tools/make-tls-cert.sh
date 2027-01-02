#!/usr/bin/env bash
# Makes a self-signed certificate and its key, to try a broker with TLS on this machine: cert.pem and
# key.pem in target/tls/, for the names localhost, 127.0.0.1 and broker (the compose file's service).
# A certificate that is still good for a day is kept, so that a running broker and its clients agree.
set -euo pipefail

dir="$(cd "$(dirname "$0")/.." && pwd)/target/tls"
mkdir -p "$dir"
if [[ ! -s "$dir/key.pem" ]] || ! openssl x509 -checkend 86400 -noout -in "$dir/cert.pem" >/dev/null 2>&1; then
    # not a CA certificate: a client that checks that refuses one as a server's
    printf '%s\n' '[req]' 'distinguished_name = name' 'x509_extensions = server' 'prompt = no' \
        '[name]' 'CN = localhost' '[server]' 'basicConstraints = critical, CA:FALSE' \
        'subjectAltName = DNS:localhost, DNS:broker, IP:127.0.0.1' >"$dir/openssl.cnf"
    openssl req -x509 -newkey rsa:2048 -nodes -days 30 -config "$dir/openssl.cnf" \
        -keyout "$dir/key.pem" -out "$dir/cert.pem" 2>/dev/null
fi
# the containers run as other users; the key is good for a test broker alone
chmod 755 "$dir"
chmod 644 "$dir/key.pem" "$dir/cert.pem"
echo "certificate to trust: $dir/cert.pem"
