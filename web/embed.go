// Package web embeds the single-page explorer assets.
package web

import "embed"

// FS holds the explorer's HTML, CSS and JS.
//
//go:embed index.html style.css app.js
var FS embed.FS
