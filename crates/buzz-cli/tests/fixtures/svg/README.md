# SVG fixture corpus (Kettle #542)

A byte-for-byte copy of `fixtures/svg` in delineatormedia/kettle at
`30603272c1786cadf5acbdfc64230b929080e40f` (PR #569 merged; squash of f15b8f9). The Go validator (`hostd/internal/svgsafe`), the
kettle-app TypeScript port and `crates/buzz-cli/src/svgsafe.rs` must return
the verdict and code in `manifest.json` for every file. When the Kettle corpus
changes, copy it here again and update this commit.
