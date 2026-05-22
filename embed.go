// Package chronograph embeds the migrations + web UI directories so the
// binary stays self-contained. Loaded at root because Go's //go:embed cannot
// traverse upwards out of the source file's directory.
package chronograph

import "embed"

//go:embed migrations
var Migrations embed.FS

//go:embed web
var WebUI embed.FS
