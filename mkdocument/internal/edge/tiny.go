//go:build tiny

package edge

// TinyFootprint reports that the tiny-footprint build excludes server,
// protocol and TLS packages (the edge/embedded dependency graph only links
// storage, doc, codec, txn and WAL).
const TinyFootprint = true
