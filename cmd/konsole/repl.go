package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"github.com/chzyer/readline"

	"github.com/solidstate-db/solidstate/internal/rack"
)

// Konsole holds the interactive session state.
type Konsole struct {
	conn net.Conn
	r    *rack.Reader
	w    *rack.Writer
	rl   *readline.Instance
	host string
	port string
}

// newKonsole creates a Konsole and connects to the SolidState server.
func newKonsole(host, port string) (*Konsole, error) {
	addr := net.JoinHostPort(host, port)
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("could not connect to %s: %w", addr, err)
	}

	k := &Konsole{
		conn: conn,
		r:    rack.NewReader(conn, 8192),
		w:    rack.NewWriter(conn, 8192),
		host: host,
		port: port,
	}

	prompt := k.buildPrompt(true)
	rl, err := readline.NewEx(&readline.Config{
		Prompt:            prompt,
		HistoryFile:       historyFile(),
		AutoComplete:      newCompleter(),
		InterruptPrompt:   "^C",
		EOFPrompt:         "exit",
		HistorySearchFold: true,
	})
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("readline init: %w", err)
	}
	k.rl = rl

	return k, nil
}

// buildPrompt constructs the coloured prompt string.
func (k *Konsole) buildPrompt(connected bool) string {
	dot := colorPromptConnected + "●" + reset
	if !connected {
		dot = colorPromptDisconnected + "●" + reset
	}
	return fmt.Sprintf("%s %s%s%s %s❯%s ",
		dot,
		colorPromptText, k.host+":"+k.port, reset,
		colorPromptArrow, reset,
	)
}

// run is the main REPL loop.
func (k *Konsole) run() {
	defer k.conn.Close()
	defer k.rl.Close()

	printBanner()

	// Quick PING to verify the connection.
	if err := k.ping(); err != nil {
		fmt.Printf("  %s⚠ Warning: initial PING failed: %s%s\n\n", fgBrightYellow, err, reset)
	} else {
		fmt.Printf("  %s✓ Connected to SolidState at %s:%s%s\n\n", fgBrightGreen, k.host, k.port, reset)
	}

	for {
		line, err := k.rl.Readline()
		if err != nil {
			if err == readline.ErrInterrupt {
				if len(line) == 0 {
					fmt.Printf("\n%sUse EXIT or QUIT to disconnect.%s\n", dim+fgGray, reset)
					continue
				}
				continue
			}
			if err == io.EOF {
				fmt.Printf("\n%sGoodbye!%s\n", fgBrightCyan, reset)
				return
			}
			break
		}

		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		// Handle local commands.
		upper := strings.ToUpper(line)
		switch {
		case upper == "EXIT" || upper == "QUIT":
			fmt.Printf("%s  ✦ Disconnected. Goodbye!%s\n", fgBrightCyan, reset)
			return
		case upper == "CLEAR" || upper == "CLS":
			fmt.Print("\033[2J\033[H") // ANSI clear screen + home
			continue
		case upper == "HELP":
			printHelp()
			continue
		}

		// Parse and send command to server.
		args := parseCommandLine(line)
		if len(args) == 0 {
			continue
		}

		start := time.Now()
		resp, err := k.sendCommand(args)
		elapsed := time.Since(start)

		if err != nil {
			fmt.Printf("%s  ✗ Connection error: %s%s\n", fgBrightRed, err, reset)
			k.rl.SetPrompt(k.buildPrompt(false))
			continue
		}

		renderValue(resp)
		fmt.Printf("%s  (%s)%s\n", colorLatency, formatDuration(elapsed), reset)
	}
}

// ping sends a PING and checks for PONG.
func (k *Konsole) ping() error {
	elems := []rack.Value{rack.BulkStringStr("PING")}
	cmd := rack.ArrayValue(elems...)
	if err := k.w.WriteAndFlush(cmd); err != nil {
		return err
	}
	resp, err := k.r.Read()
	if err != nil {
		return err
	}
	if resp.Type == rack.TypeSimpleString && string(resp.Str) == "PONG" {
		return nil
	}
	return fmt.Errorf("unexpected response: %s", valueToString(resp))
}

// sendCommand sends a RACK array command and returns the response.
func (k *Konsole) sendCommand(args []string) (rack.Value, error) {
	elems := make([]rack.Value, len(args))
	for i, a := range args {
		elems[i] = rack.BulkStringStr(a)
	}
	cmd := rack.ArrayValue(elems...)

	if err := k.w.WriteAndFlush(cmd); err != nil {
		return rack.Value{}, err
	}
	return k.r.Read()
}

// parseCommandLine splits a command line into tokens, respecting double-quoted strings.
func parseCommandLine(line string) []string {
	var args []string
	var current strings.Builder
	inQuotes := false

	for i := 0; i < len(line); i++ {
		ch := line[i]
		switch {
		case ch == '"' && !inQuotes:
			inQuotes = true
		case ch == '"' && inQuotes:
			inQuotes = false
		case ch == ' ' && !inQuotes:
			if current.Len() > 0 {
				args = append(args, current.String())
				current.Reset()
			}
		case ch == '\\' && inQuotes && i+1 < len(line):
			// Escape sequences inside quotes.
			i++
			switch line[i] {
			case 'n':
				current.WriteByte('\n')
			case 't':
				current.WriteByte('\t')
			case '"':
				current.WriteByte('"')
			case '\\':
				current.WriteByte('\\')
			default:
				current.WriteByte('\\')
				current.WriteByte(line[i])
			}
		default:
			current.WriteByte(ch)
		}
	}
	if current.Len() > 0 {
		args = append(args, current.String())
	}
	return args
}

// printHelp prints categorised command help.
func printHelp() {
	fmt.Println()
	// Print categories in a fixed order.
	order := []string{"Connection", "String", "Key", "Server"}
	for _, cat := range order {
		cmds, ok := commandDefs[cat]
		if !ok {
			continue
		}
		fmt.Printf("  %s%s%s\n", colorHelpCat, cat, reset)
		for _, c := range cmds {
			fmt.Printf("    %s%-12s%s %s%s%s\n", colorHelpCmd, c.Name, reset, colorHelpDesc, c.Desc, reset)
		}
		fmt.Println()
	}
	fmt.Printf("  %sLocal Commands%s\n", colorHelpCat, reset)
	fmt.Printf("    %s%-12s%s %sClear the screen%s\n", colorHelpCmd, "CLEAR", reset, colorHelpDesc, reset)
	fmt.Printf("    %s%-12s%s %sShow this help message%s\n", colorHelpCmd, "HELP", reset, colorHelpDesc, reset)
	fmt.Printf("    %s%-12s%s %sDisconnect and exit%s\n", colorHelpCmd, "EXIT", reset, colorHelpDesc, reset)
	fmt.Println()
}

// formatDuration formats a duration in a human-friendly way.
func formatDuration(d time.Duration) string {
	switch {
	case d < time.Microsecond:
		return fmt.Sprintf("%dns", d.Nanoseconds())
	case d < time.Millisecond:
		return fmt.Sprintf("%.1fµs", float64(d.Nanoseconds())/1000)
	case d < time.Second:
		return fmt.Sprintf("%.2fms", float64(d.Nanoseconds())/1e6)
	default:
		return fmt.Sprintf("%.3fs", d.Seconds())
	}
}

// historyFile returns the path for readline history persistence.
func historyFile() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return home + string(os.PathSeparator) + ".solidstate_history"
}
