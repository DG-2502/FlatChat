package main

import (
	"net"
	"strconv"
	"strings"
	"testing"

	"FlatChat/internal/chat"
)

func TestCreateStartsServerAndJoinsAsHost(t *testing.T) {
	var output strings.Builder
	err := run([]string{"create", "0"}, strings.NewReader("host message\n"), &output)
	if err != nil {
		t.Fatal(err)
	}

	result := output.String()
	if !strings.Contains(result, "Chat is listening on port ") {
		t.Fatalf("missing hosting message in output %q", result)
	}
	if !strings.Contains(result, "host message\n") {
		t.Fatalf("host did not receive its own message: %q", result)
	}
}

func TestParseAddress(t *testing.T) {
	tests := []struct {
		value string
		want  string
	}{
		{value: "9000", want: "127.0.0.1:9000"},
		{value: "chat.example:4321", want: "chat.example:4321"},
		{value: "[::1]:4321", want: "[::1]:4321"},
	}

	for _, test := range tests {
		t.Run(test.value, func(t *testing.T) {
			got, err := parseAddress(test.value)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("got %q, want %q", got, test.want)
			}
		})
	}
}

func TestJoinConnectsAndSendsMessages(t *testing.T) {
	server, listener, err := chat.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go server.Serve(listener)

	port := listener.Addr().(*net.TCPAddr).Port
	var output strings.Builder
	err = run([]string{"join", strconv.Itoa(port)}, strings.NewReader("hello from client\n"), &output)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "hello from client\n") {
		t.Fatalf("client did not receive its broadcast: %q", output.String())
	}
}
