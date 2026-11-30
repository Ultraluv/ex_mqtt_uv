#!/usr/bin/env bash
# Generates self-signed development CA and server certificates for localhost / 127.0.0.1.
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

cat > ext.cnf <<EOF
subjectAltName=IP:127.0.0.1,DNS:localhost
EOF

openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout ca.key -out ca.crt -days 365 \
  -subj "/CN=ExMqttDevCA"

openssl req -newkey rsa:2048 -nodes \
  -keyout server.key -out server.csr \
  -subj "/CN=localhost"

openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 365 -extfile ext.cnf

rm -f server.csr ext.cnf ca.srl
echo "Generated dev certs in $DIR:"
ls -la "$DIR"
