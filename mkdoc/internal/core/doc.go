// Package core contains shared leaf types used by every mkdoc package:
// errors, identifiers (ObjectID and friends), the BSON-like Value/Document model,
// configuration, clocks (including hybrid logical clocks), durability levels,
// and a minimal metrics interface.
//
// core must depend only on the Go standard library (and never on other mkdoc
// packages) so every layer can import it without cycles.
package core
