# Third-party components

Seagull RPC is available under the [Apache License 2.0](LICENSE). Dependencies retain their own licenses. [go.mod](go.mod) lists the module versions and [go.sum](go.sum) records download checksums. The module uses Pion WebRTC, quic-go, Gorilla WebSocket, CIRCL, klauspost/compress, OpenTelemetry and Limen, among others.

The set of linked modules depends on the packages and build tags. Inspect the specific binary with `go version -m bin/seagull`. To locate the source and license files of downloaded dependencies, run `go list -m -f '{{if .Dir}}{{.Path}} {{.Version}} {{.Dir}}{{end}}' all`.

Generated web clients use a [separate SDK](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/THIRD_PARTY.md). Its standalone browser module includes dependency notices. Keep the relevant license texts and notices with the components you distribute.
