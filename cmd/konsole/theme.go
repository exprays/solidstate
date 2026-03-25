// Package main implements the Konsole interactive terminal client for SolidState.
package main

import "fmt"

// ── ANSI escape sequences ─────────────────────────────────────────────────── //

const (
	reset     = "\033[0m"
	bold      = "\033[1m"
	dim       = "\033[2m"
	italic    = "\033[3m"
	underline = "\033[4m"
	blink     = "\033[5m"

	// Foreground colours — extended 256-colour palette.
	fgBlack   = "\033[30m"
	fgRed     = "\033[31m"
	fgGreen   = "\033[32m"
	fgYellow  = "\033[33m"
	fgBlue    = "\033[34m"
	fgMagenta = "\033[35m"
	fgCyan    = "\033[36m"
	fgWhite   = "\033[37m"
	fgGray    = "\033[90m"

	// Bright foreground.
	fgBrightRed     = "\033[91m"
	fgBrightGreen   = "\033[92m"
	fgBrightYellow  = "\033[93m"
	fgBrightBlue    = "\033[94m"
	fgBrightMagenta = "\033[95m"
	fgBrightCyan    = "\033[96m"
	fgBrightWhite   = "\033[97m"

	// Background colours.
	bgBlack = "\033[40m"
	bgGray  = "\033[100m"
)

// ── Neon cyberpunk colour helpers ─────────────────────────────────────────── //

// fg256 returns an ANSI foreground colour from the 256-colour palette.
func fg256(code int) string { return fmt.Sprintf("\033[38;5;%dm", code) }

// bg256 returns an ANSI background colour from the 256-colour palette.
func bg256(code int) string { return fmt.Sprintf("\033[48;5;%dm", code) }

// rgb returns an ANSI true-colour (24-bit) foreground escape.
func rgb(r, g, b int) string { return fmt.Sprintf("\033[38;2;%d;%d;%dm", r, g, b) }

// ── Theme tokens ──────────────────────────────────────────────────────────── //

var (
	// Prompt colours.
	colorPromptConnected    = fgBrightGreen
	colorPromptDisconnected = fgBrightRed
	colorPromptArrow        = fgBrightCyan
	colorPromptText         = bold + fgBrightWhite

	// Response type colours.
	colorSimpleString = fgBrightGreen
	colorError        = bold + fgBrightRed
	colorErrorCode    = bold + fgRed
	colorInteger      = fgBrightCyan
	colorBulkString   = fgBrightYellow
	colorNull         = dim + fgGray
	colorBoolTrue     = bold + fgBrightGreen
	colorBoolFalse    = bold + fgBrightRed
	colorDouble       = fgBrightMagenta
	colorArrayIndex   = dim + fgGray
	colorMapKey       = fgBrightCyan
	colorMapSep       = dim + fgGray

	// Latency display.
	colorLatency = dim + fgGray

	// Help colours.
	colorHelpCmd  = bold + fgBrightCyan
	colorHelpDesc = fgWhite
	colorHelpCat  = bold + underline + fgBrightMagenta

	// Banner gradient (neon blue → cyan → green).
	bannerGradient = []string{
		rgb(0, 150, 255),
		rgb(0, 170, 255),
		rgb(0, 190, 240),
		rgb(0, 210, 220),
		rgb(0, 230, 200),
		rgb(0, 240, 180),
		rgb(0, 250, 160),
		rgb(0, 255, 140),
		rgb(20, 255, 120),
		rgb(50, 255, 100),
	}
)

// ── Banner ────────────────────────────────────────────────────────────────── //

var bannerLines = []string{
	`   ____        ___     __   ____  __        __     `,
	`  / __/ ___   / (_)___/ /  / __/ / /_ ___ _/ /_ ___`,
	` _\ \  / _ \ / / // _  /  _\ \  / __// _ '/ __// -_)`,
	`/___/  \___//_/_/ \_,_/  /___/  \__/ \_,_/\__/ \__/`,
	`                                                    `,
	`  ╦╔═ ╔═╗ ╔╗╔ ╔═╗ ╔═╗ ╦   ╔═╗                     `,
	`  ╠╩╗ ║ ║ ║║║ ╚═╗ ║ ║ ║   ║╣                      `,
	`  ╩ ╩ ╚═╝ ╝╚╝ ╚═╝ ╚═╝ ╩═╝ ╚═╝                     `,
}

func printBanner() {
	fmt.Println()
	for i, line := range bannerLines {
		ci := i % len(bannerGradient)
		fmt.Printf("  %s%s%s\n", bannerGradient[ci], line, reset)
	}
	fmt.Printf("\n  %s%sSolidState Interactive Terminal%s\n", bold, fgBrightCyan, reset)
	fmt.Printf("  %sType HELP for commands · EXIT to quit%s\n\n", dim+fgGray, reset)
}

// ── Box drawing helpers ───────────────────────────────────────────────────── //

const (
	boxH  = "─"
	boxV  = "│"
	boxTL = "┌"
	boxTR = "┐"
	boxBL = "└"
	boxBR = "┘"
	boxT  = "┬"
	boxB  = "┴"
	boxVR = "├"
	boxVL = "┤"
	boxX  = "┼"
)
