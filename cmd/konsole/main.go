// Command konsole is the SolidState interactive terminal client (Konsole).
//
// Usage:
//
//	konsole                     Launch with interactive host/port prompts
//	konsole --host 10.0.0.1     Specify host (prompts for port)
//	konsole -h 10.0.0.1 -p 7000 Specify both host and port
package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
)

var version = "dev"

func main() {
	var host, port string

	root := &cobra.Command{
		Use:     "konsole",
		Short:   "Konsole — SolidState interactive terminal",
		Version: version,
		RunE: func(cmd *cobra.Command, args []string) error {
			// If --host or --port weren't provided, prompt interactively.
			reader := bufio.NewReader(os.Stdin)

			if host == "" {
				host = promptInput(reader, "Host", "127.0.0.1")
			}
			if port == "" {
				port = promptInput(reader, "Port", "6379")
			}

			fmt.Printf("\n%s  ⟡ Connecting to %s:%s …%s\n", fgBrightCyan, host, port, reset)

			k, err := newKonsole(host, port)
			if err != nil {
				fmt.Printf("\n%s  ✗ %s%s\n", fgBrightRed, err, reset)
				os.Exit(1)
			}
			k.run()
			return nil
		},
	}

	f := root.Flags()
	f.StringVarP(&host, "host", "H", "", "SolidState server hostname (default: prompted)")
	f.StringVarP(&port, "port", "p", "", "SolidState server port (default: prompted)")

	root.SilenceUsage = true
	root.SilenceErrors = true

	if err := root.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "%s%s%s\n", fgBrightRed, err, reset)
		os.Exit(1)
	}
}

// promptInput prints a styled prompt and reads user input. If the user presses
// Enter without typing anything, defaultVal is returned.
func promptInput(reader *bufio.Reader, label, defaultVal string) string {
	fmt.Printf("  %s%s%s %s[%s]%s%s: %s",
		bold, fgBrightCyan, label,
		dim, defaultVal, reset,
		colorPromptArrow, reset,
	)
	input, _ := reader.ReadString('\n')
	input = strings.TrimSpace(input)
	if input == "" {
		return defaultVal
	}
	return input
}
