package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := runContext(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, input io.Reader, output io.Writer) error {
	return runContext(context.Background(), args, input, output)
}

func runContext(ctx context.Context, args []string, input io.Reader, output io.Writer) error {
	if len(args) == 0 {
		return usageError()
	}

	switch args[0] {
	case "create":
		if len(args) < 2 || len(args) > 3 {
			return usageError()
		}
		nickname, err := validateNickname(args[1])
		if err != nil {
			return err
		}
		port := 9000
		if len(args) == 3 {
			parsedPort, err := parsePort(args[2], true)
			if err != nil {
				return err
			}
			port = parsedPort
		}

		server, listener, err := Listen(net.JoinHostPort("", strconv.Itoa(port)))
		if err != nil {
			return err
		}

		actualPort := listener.Addr().(*net.TCPAddr).Port
		if _, err := fmt.Fprintf(output, "Chat is listening on port %d.\nTo join from another machine, run: flatchat join <username> <host>:%d\n", actualPort, actualPort); err != nil {
			_ = server.Close()
			return err
		}
		return runHostedClient(ctx, server, listener, nickname, input, output)

	case "join":
		if len(args) != 3 {
			return usageError()
		}
		nickname, err := validateNickname(args[1])
		if err != nil {
			return err
		}
		address, err := parseAddress(args[2])
		if err != nil {
			return err
		}
		return runClient(ctx, address, nickname, input, output)

	default:
		return usageError()
	}
}

func runHostedClient(ctx context.Context, server *Server, listener net.Listener, nickname string, input io.Reader, output io.Writer) error {
	clientCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	clientDone := make(chan error, 1)
	go func() {
		clientDone <- runClient(clientCtx, net.JoinHostPort("127.0.0.1", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)), nickname, input, output)
	}()

	select {
	case clientErr := <-clientDone:
		cancel()
		closeErr := server.Close()
		serveErr := <-serveDone
		if clientErr != nil {
			return clientErr
		}
		if closeErr != nil {
			return closeErr
		}
		return serveErr
	case serveErr := <-serveDone:
		cancel()
		_ = server.Close()
		<-clientDone
		if ctx.Err() != nil {
			return nil
		}
		if serveErr != nil {
			return serveErr
		}
		return errors.New("chat server stopped unexpectedly")
	case <-ctx.Done():
		cancel()
		_ = server.Close()
		<-clientDone
		<-serveDone
		return nil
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
	// Atoi intentionally accepts leading zeroes, so values such as "007" work.
	port, err := strconv.Atoi(value)
	if err != nil || port < 0 || port > 65535 || (!allowZero && port == 0) {
		min := 1
		if allowZero {
			min = 0
		}
		return 0, fmt.Errorf("invalid port %q: expected a number between %d and 65535", value, min)
	}
	return port, nil
}

func usageError() error {
	return errors.New("usage: flatchat create <username> [port] | flatchat join <username> <host:port|port>")
}
