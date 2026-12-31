# Keys for the TLS tests

These are throwaway keys made only for these tests. They protect nothing. `cert.pem` is a
self-signed certificate for `localhost`, valid for 100 years, and every key file holds the same
private key of it. OpenSSL made them, so the tests show that the broker reads what operators have.

| File | Form | Passphrase |
|---|---|---|
| `key-aes.pem` | PKCS #8, PBKDF2 with HMAC-SHA256, AES-256 | `correct-horse` |
| `key-scrypt.pem` | PKCS #8, scrypt, AES-256 | `battery-staple` |
| `key-sha1.pem` | PKCS #8, PBKDF2 with HMAC-SHA1, AES-256 | `correct-horse` |
| `key-3des.pem` | PKCS #8, PBKDF2 with HMAC-SHA256, Triple DES | `correct-horse` |
| `key-traditional.pem` | the older `Proc-Type: 4,ENCRYPTED` form, AES-256 | `correct-horse` |

`wrong-213` is not the passphrase of `key-aes.pem`, but decrypting with it ends in valid padding
around bytes that are not a key. A new `key-aes.pem` needs a new such value: try passphrases until
`openssl pkcs8 -in key-aes.pem -passin pass:wrong-N` fails with something other than `bad decrypt`.

## The commands

Made with OpenSSL 3.5.5, in this folder. `plain.pem` is deleted afterwards.

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -noenc -subj /CN=localhost \
  -addext subjectAltName=DNS:localhost -addext basicConstraints=critical,CA:FALSE \
  -days 36500 -keyout plain.pem -out cert.pem
openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA256 -iter 2048 -in plain.pem -passout pass:correct-horse -out key-aes.pem
openssl pkcs8 -topk8 -scrypt -in plain.pem -passout pass:battery-staple -out key-scrypt.pem
openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA1 -iter 2048 -in plain.pem -passout pass:correct-horse -out key-sha1.pem
openssl pkcs8 -topk8 -v2 des3 -v2prf hmacWithSHA256 -iter 2048 -in plain.pem -passout pass:correct-horse -out key-3des.pem
openssl pkey -traditional -aes256 -in plain.pem -passout pass:correct-horse -out key-traditional.pem
rm plain.pem
```
