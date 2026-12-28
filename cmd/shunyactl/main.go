// shunyactl is an interactive prompt for a ShunyaDB server.
//
//	get <key>
//	set <key> <value>
//	del <key>
//	range <start> [end] <limit>
package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/ssg2526/shunyaDB/client"
	"github.com/ssg2526/shunyaDB/config"
)

func main() {
	addr := flag.String("addr", "", "server address (default: host and port from config.yaml)")
	flag.Parse()
	if *addr == "" {
		config.InitConfig()
		*addr = net.JoinHostPort(config.ShunyaConfigs.Host, strconv.Itoa(config.ShunyaConfigs.Port))
	}

	c, err := client.Dial(*addr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error connecting to server:", err)
		os.Exit(1)
	}
	defer c.Close()

	in := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !in.Scan() {
			return
		}
		if out := run(c, strings.Fields(in.Text())); out != "" {
			fmt.Println(out)
		}
	}
}

// run executes one command line and returns what to print.
func run(c *client.Client, args []string) string {
	if len(args) == 0 {
		return ""
	}
	switch cmd, rest := strings.ToLower(args[0]), args[1:]; {
	case cmd == "get" && len(rest) == 1:
		value, err := c.Get([]byte(rest[0]))
		if err != nil {
			return "error: " + err.Error()
		}
		if value == nil {
			return "(nil)"
		}
		return string(value)

	case cmd == "set" && len(rest) == 2:
		if err := c.Set([]byte(rest[0]), []byte(rest[1])); err != nil {
			return "error: " + err.Error()
		}
		return "OK"

	case cmd == "del" && len(rest) == 1:
		if err := c.Del([]byte(rest[0])); err != nil {
			return "error: " + err.Error()
		}
		return "OK"

	case cmd == "range" && (len(rest) == 2 || len(rest) == 3):
		limit, err := strconv.Atoi(rest[len(rest)-1])
		if err != nil {
			return "error: the limit must be a number"
		}
		var end []byte
		if len(rest) == 3 {
			end = []byte(rest[1])
		}
		entries, next, err := c.Range([]byte(rest[0]), end, limit)
		if err != nil {
			return "error: " + err.Error()
		}
		var out strings.Builder
		for _, e := range entries {
			fmt.Fprintf(&out, "%s %s\n", e.Key, e.Value)
		}
		if next != nil {
			fmt.Fprintf(&out, "(more from %s)", next)
		} else {
			out.WriteString("(end)")
		}
		return out.String()

	default:
		return "usage: get <key> | set <key> <value> | del <key> | range <start> [end] <limit>"
	}
}
