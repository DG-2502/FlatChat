package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"

	"FlatChat/internal/chat"
)

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, input io.Reader, output io.Writer) error {
	if len(args) == 0 {
		return usageError()
	}

	switch args[0] {
	case "create":
		if len(args) > 2 {
			return usageError()
		}
		port := 9000
		if len(args) == 2 {
			parsedPort, err := parsePort(args[1], true)
			if err != nil {
				return err
			}
			port = parsedPort
		}

		server, listener, err := chat.Listen(net.JoinHostPort("", strconv.Itoa(port)))
		if err != nil {
			return err
		}
		defer listener.Close()
		go server.Serve(listener)

		actualPort := listener.Addr().(*net.TCPAddr).Port
		if _, err := fmt.Fprintf(output, "Chat is listening on port %d.\nTo join from another machine, run: flatchat join <host>:%d\n", actualPort, actualPort); err != nil {
			return err
		}
		return chat.RunClient(net.JoinHostPort("127.0.0.1", strconv.Itoa(actualPort)), input, output)

	case "join":
		if len(args) != 2 {
			return usageError()
		}
		address, err := parseAddress(args[1])
		if err != nil {
			return err
		}
		return chat.RunClient(address, input, output)

	default:
		return usageError()
	}
}

func parseAddress(value string) (string, error) {
	if port, err := parsePort(value, false); err == nil {
		return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), nil
	}

	host, portText, err := net.SplitHostPort(value)
	if err != nil || host == "" {
		return "", fmt.Errorf("invalid address %q: use a port or host:port", value)
	}
	port, err := parsePort(portText, false)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func parsePort(value string, allowZero bool) (int, error) {
	port, err := strconv.Atoi(value)
	if err != nil || port < 0 || port > 65535 || (!allowZero && port == 0) {
		return 0, fmt.Errorf("invalid port %q: expected a number between %d and 65535", value, map[bool]int{true: 0, false: 1}[allowZero])
	}
	return port, nil
}

func usageError() error {
	return errors.New("usage: flatchat create [port] | flatchat join <host:port|port>")
}
