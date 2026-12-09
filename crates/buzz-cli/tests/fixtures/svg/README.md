# SVG fixture corpus (Kettle #542)

A byte-for-byte copy of `fixtures/svg` in delineatormedia/kettle at
`a8e4a4a037a14f9b5a4115c5d5bb6ce0c7a2726d` (PR #569). The Go validator (`hostd/internal/svgsafe`), the
kettle-app TypeScript port and `crates/buzz-cli/src/svgsafe.rs` must return
the verdict and code in `manifest.json` for every file. When the Kettle corpus
changes, copy it here again and update this commit.
