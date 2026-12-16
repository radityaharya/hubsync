# Fuzzing

Native Go fuzz targets cover every parser and decoder that takes untrusted or
operator input. They live in `fuzz_*_test.go` next to the code.

| Package | Targets | Main oracles |
| --- | --- | --- |
| `internal/wire` | `FuzzDecoder`, `FuzzDecoderTruncated`, `FuzzRowRoundTrip`, `FuzzDecodeJSONBodies` (config, load begin, load finish), `FuzzHelloRequest`, `FuzzDecodeError`, `FuzzErrorEnvelopeRoundTrip`, `FuzzNegotiate`, `FuzzCompressFraming`, `FuzzDecompressGarbage` | no panic or hang; errors are protocol errors; `io.ErrUnexpectedEOF` never becomes `io.EOF` (D-018); accepted input round trips byte for byte; numbers stay JSON text |
| `internal/route` | `FuzzBuildPredicate`, `FuzzBuildPredicateNoMatch` | generated SQL has no `;`, quote, comment or stray `$`; every unquoted identifier is on an allowlist; the token stream equals the operator's filter with `:target` read as `$4` |
| `internal/syncconf` | `FuzzParse`, `FuzzFilterTokens` | accepted file validates again; normalise, expand, diff and hash are total and deterministic; lexers stay in lockstep |
| `internal/config` | `FuzzConfigParse`, `FuzzConfigEnvOverride` | errors wrap `ErrInvalid`; accepted config validates; no secret in `String`, `LogValue` or `Redacted` |
| `internal/outbox` | `FuzzStreamRowEncoding`, `FuzzWithPredicate`, `FuzzLastErrorText` | jsonb text survives the wire byte exact; predicate splice is verbatim; `last_error` is storable text |
| `internal/load` | `FuzzRewriteFilter`, `FuzzQuoteTable`, `FuzzValidSnapshotID` | the node id literal stays a token of its own; quoted identifiers decode to the input; only `[0-9A-F-]` snapshot ids |

Every input also has a 10 s deadline (hang oracle).

## Run

```
make fuzz                 # every target, 30 s each, one after the other
make fuzz FUZZTIME=2m     # what the nightly workflow runs
go test -run='^$' -fuzz='^FuzzDecoder$' -fuzztime=60s ./internal/wire   # one target
```

`go test -fuzz` runs one target per invocation, so `make fuzz` loops over the
`FUZZ_TARGETS` list in the `Makefile`. Add a new target there.

`go test` and `make test` run each target once over its seed corpus and over
`testdata/fuzz/<Target>/`, so a fixed crash stays covered.

## When a target fails

1. The fuzzer writes the minimised input to `testdata/fuzz/<Target>/<hash>`
   inside the package and prints `go test -run=<Target>/<hash>`.
2. Reproduce with that command. Write a regression test named
   `Test..._FUZZ_...` that fails for the same reason (bug first, then fix).
3. Fix the code. Commit the testdata file with the fix; it is the regression
   input.
4. If the oracle was too strict (the input is legitimately rejected), fix the
   oracle and say why in a comment. Do not delete the corpus file.

Do not commit the cache in `$GOCACHE/fuzz`; only `testdata/fuzz` belongs in git.
