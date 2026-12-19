# Dev secrets

Everything generated in this directory is for the local Docker Compose stack only.
Do not copy any of it into a real deployment. Run `make dev-secrets` (or
`scripts/dev-secrets.sh`) to create the files below; they are git-ignored.

- `store1.token`, `store2.token`: placeholder API tokens for the two demo
  agents. The real hub stores only the SHA-256 of each token in
  `hs_node.token_hash`; replace these values before any non-local use.
- `tls.crt`, `tls.key`: self-signed development certificate for `hub` and
  `lb`. Replace with real certificates for any non-local use.
