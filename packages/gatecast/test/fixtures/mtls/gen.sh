#!/bin/sh
# Regenerates the mTLS fixtures: a CA, leaves it signed, and one self-signed
# stranger. Used by the TS⇄Rust certificate-identity conformance test and by
# the Rust handshake tests. Run from this directory.
set -e
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 36500 -subj "/C=US/O=Example/CN=Example CA" >/dev/null 2>&1
leaf() { # name subject san
  openssl req -newkey rsa:2048 -nodes -keyout "$1.key" -out "$1.csr" -subj "$2" >/dev/null 2>&1
  if [ -n "$3" ]; then printf "subjectAltName=%s\n" "$3" > "$1.ext"; else : > "$1.ext"; fi
  openssl x509 -req -in "$1.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -out "$1.pem" -days 36500 -extfile "$1.ext" >/dev/null 2>&1
  rm -f "$1.csr" "$1.ext"
}
leaf alice "/O=Example/CN=alice" ""
leaf device "/C=US/ST=CA/O=Example Devices/OU=Fleet/CN=device-42" "DNS:device-42.example,DNS:alt.example,IP:10.1.2.3,email:ops@example.com,URI:spiffe://example/device/42"
leaf nocn "/O=Example/OU=NoName" "DNS:only-san.example"
leaf comma "/O=Example, Inc./CN=Smith\\, John" ""
openssl req -x509 -newkey rsa:2048 -nodes -keyout stranger.key -out stranger.pem -days 36500 -subj "/CN=stranger" >/dev/null 2>&1
rm -f ca.srl
