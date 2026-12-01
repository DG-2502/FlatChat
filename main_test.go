package main

import (
	"net"
	"strconv"
	"strings"
	"testing"
)

func TestCreateStartsServerAndJoinsAsHost(t *testing.T) {
	var output strings.Builder
	err := run([]string{"create", "host", "0"}, strings.NewReader("host message\n"), &output)
	if err != nil {
		t.Fatal(err)
	}

	result := output.String()
	if !strings.Contains(result, "Chat is listening on ") {
		t.Fatalf("missing hosting message in output %q", result)
	}
	if strings.Contains(result, "[::]") || strings.Contains(result, "0.0.0.0") {
		t.Fatalf("hosting output advertised an unusable wildcard address: %q", result)
	}
	if !strings.Contains(result, "> ") {
		t.Fatalf("host did not see the input prompt: %q", result)
	}
	if strings.Contains(result, "host message") {
		t.Fatalf("host's message was copied to output: %q", result)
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

func TestParseAddressRejectsInvalidPorts(t *testing.T) {
	for _, value := range []string{"0", "65536", "-1", "example.com:0"} {
		t.Run(value, func(t *testing.T) {
			if _, err := parseAddress(value); err == nil {
				t.Fatalf("expected %q to be rejected", value)
			}
		})
	}
}

func TestUsernameIsRequired(t *testing.T) {
	if err := run([]string{"join", " ", "9000"}, strings.NewReader(""), &strings.Builder{}); err == nil {
		t.Fatal("expected an empty username to be rejected")
	}
	if _, err := validateNickname("user\nname"); err == nil || !strings.Contains(err.Error(), "newlines") {
		t.Fatalf("expected a specific newline validation error, got %v", err)
	}
	for _, nickname := range []string{"user name", strings.Repeat("x", maxNicknameLen+1)} {
		if _, err := validateNickname(nickname); err == nil {
			t.Errorf("expected nickname %q to be rejected", nickname)
		}
	}
}

func TestJoinConnectsAndSendsMessages(t *testing.T) {
	_, listener := startTestServer(t)
	watcher := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, watcher, "watcher")
	port := listener.Addr().(*net.TCPAddr).Port
	var output strings.Builder
	err := run([]string{"join", "bob", strconv.Itoa(port)}, strings.NewReader("hello from client\n"), &output)
	if err != nil {
		t.Fatal(err)
	}
	if message := watcher.readLine(t); message != "*** bob joined\n" {
		t.Fatalf("got %q, want bob join notice", message)
	}
	if message := watcher.readLine(t); message != "bob < hello from client\n" {
		t.Fatalf("got %q, want %q", message, "bob < hello from client\n")
	}
	if !strings.Contains(output.String(), "> ") {
		t.Fatalf("client did not print an input prompt: %q", output.String())
	}
	if strings.Contains(output.String(), "hello from client") {
		t.Fatalf("client copied its own message to output: %q", output.String())
	}
}

func TestParsePortRejectsInvalidValues(t *testing.T) {
	for _, value := range []string{"0", "65536", "-1", "abc"} {
		t.Run(value, func(t *testing.T) {
			if _, err := parsePort(value, false); err == nil {
				t.Fatalf("expected %q to be rejected", value)
			}
		})
	}
	if got, err := parsePort("007", false); err != nil || got != 7 {
		t.Fatalf("parsePort(007) = %d, %v; want 7, nil", got, err)
	}
}
