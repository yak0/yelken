// Package web holds the demo pages a node serves at its root.
package web

import "embed"

//go:embed *.html *.js
var Files embed.FS
