package main

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestServerPrefixesNicknamesAndDoesNotEchoToSender(t *testing.T) {
	_, listener := startTestServer(t)
	first := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, first, "alice")
	second := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, second, "bob")

	if message := first.readLine(t); message != "*** bob joined\n" {
		t.Fatalf("got %q, want %q", message, "*** bob joined\n")
	}
	if _, err := second.Write([]byte("hello\n")); err != nil {
		t.Fatal(err)
	}
	if message := first.readLine(t); message != "bob < hello\n" {
		t.Fatalf("got %q, want %q", message, "bob < hello\n")
	}
	if err := second.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := second.r.ReadString('\n'); err == nil {
		t.Fatal("server echoed the message to its sender")
	} else {
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("expected no server echo before timeout, got %v", err)
		}
	}
}

func TestRegisterClientDoesNotHoldServerLockDuringHandshakeWrite(t *testing.T) {
	conn := &blockingWriteConn{writeStarted: make(chan struct{}), allowWrite: make(chan struct{})}
	server := &Server{clients: make(map[*chatClient]struct{})}
	client := &chatClient{conn: conn, nickname: "alice", writer: bufio.NewWriter(conn)}
	registered := make(chan error, 1)
	go func() { registered <- server.registerClient(client) }()

	select {
	case <-conn.writeStarted:
	case <-time.After(time.Second):
		close(conn.allowWrite)
		t.Fatal("registration did not start writing its handshake")
	}

	lockAcquired := make(chan struct{})
	go func() {
		server.mu.Lock()
		server.mu.Unlock()
		close(lockAcquired)
	}()
	select {
	case <-lockAcquired:
	case <-time.After(time.Second):
		close(conn.allowWrite)
		<-registered
		t.Fatal("handshake write held the server lock")
	}

	close(conn.allowWrite)
	if err := <-registered; err != nil {
		t.Fatal(err)
	}
	if conn.writeCount != 1 {
		t.Fatalf("handshake used %d writes, want one", conn.writeCount)
	}
	if got := conn.written.String(); !strings.HasPrefix(got, "OK\n*** Welcome, alice\n*** Online: 1\n*** - alice\n") {
		t.Fatalf("unexpected handshake contents %q", got)
	}
}

func TestServerRejectsClientsBeyondLimit(t *testing.T) {
	server := &Server{clients: make(map[*chatClient]struct{})}
	for i := 0; i < maxClients; i++ {
		conn := &blockingWriteConn{writeStarted: make(chan struct{}), allowWrite: make(chan struct{})}
		close(conn.allowWrite)
		client := &chatClient{
			conn:     conn,
			nickname: "user" + strconv.Itoa(i),
			writer:   bufio.NewWriter(conn),
		}
		if err := server.registerClient(client); err != nil {
			t.Fatalf("register client %d: %v", i, err)
		}
	}

	conn := &blockingWriteConn{writeStarted: make(chan struct{}), allowWrite: make(chan struct{})}
	close(conn.allowWrite)
	client := &chatClient{conn: conn, nickname: "extra", writer: bufio.NewWriter(conn)}
	if err := server.registerClient(client); err == nil || err.Error() != "server is full" {
		t.Fatalf("got registration error %v, want server is full", err)
	}
	if got := conn.written.String(); got != "ERR server full\n" {
		t.Fatalf("got rejection %q, want %q", got, "ERR server full\n")
	}
}

func TestServerCommandsAndEscapedMessages(t *testing.T) {
	_, listener := startTestServer(t)
	alice := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, alice, "alice")
	bob := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, bob, "bob")

	if message := alice.readLine(t); message != "*** bob joined\n" {
		t.Fatalf("got %q, want bob join notice", message)
	}
	if _, err := alice.Write([]byte("/INFO\n")); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"*** Online: 2\n", "*** - alice\n", "*** - bob\n"} {
		if message := alice.readLine(t); message != want {
			t.Fatalf("got %q, want %q", message, want)
		}
	}
	if _, err := alice.Write([]byte("/help\n")); err != nil {
		t.Fatal(err)
	}
	if message := alice.readLine(t); message != "*** Commands: /help, /info, /nickname <newnick>, /exit\n" {
		t.Fatalf("got %q, want command help", message)
	}

	if _, err := alice.Write([]byte("//info\n")); err != nil {
		t.Fatal(err)
	}
	if message := bob.readLine(t); message != "alice < /info\n" {
		t.Fatalf("got %q, want escaped command broadcast", message)
	}

	if _, err := alice.Write([]byte("/nickname carol\n")); err != nil {
		t.Fatal(err)
	}
	if message := alice.readLine(t); message != "*** You are now known as carol\n" {
		t.Fatalf("got %q, want nickname confirmation", message)
	}
	if message := bob.readLine(t); message != "*** alice is now known as carol\n" {
		t.Fatalf("got %q, want nickname change notice", message)
	}
	if _, err := alice.Write([]byte("renamed message\n")); err != nil {
		t.Fatal(err)
	}
	if message := bob.readLine(t); message != "carol < renamed message\n" {
		t.Fatalf("got %q, want message from renamed user", message)
	}

	if _, err := bob.Write([]byte("/nickname carol\n")); err != nil {
		t.Fatal(err)
	}
	if message := bob.readLine(t); message != "ERR nickname in use\n" {
		t.Fatalf("got %q, want duplicate nickname rejection", message)
	}

	if _, err := bob.Write([]byte("hello\n")); err != nil {
		t.Fatal(err)
	}
	if message := alice.readLine(t); message != "bob < hello\n" {
		t.Fatalf("got %q, want message from bob after rename", message)
	}
}

func TestExitCommandDisconnectsClientAndNotifiesOthers(t *testing.T) {
	_, listener := startTestServer(t)
	alice := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, alice, "alice")
	bob := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, bob, "bob")
	if message := alice.readLine(t); message != "*** bob joined\n" {
		t.Fatalf("got %q, want bob join notice", message)
	}

	if _, err := alice.Write([]byte("/exit now\n")); err != nil {
		t.Fatal(err)
	}
	if message := alice.readLine(t); message != "ERR usage: /exit\n" {
		t.Fatalf("got %q, want exit usage error", message)
	}

	if _, err := alice.Write([]byte("/exit\n")); err != nil {
		t.Fatal(err)
	}
	if message := alice.readLine(t); message != "*** You have left the chat\n" {
		t.Fatalf("got %q, want exit confirmation", message)
	}
	if message := bob.readLine(t); message != "*** alice left\n" {
		t.Fatalf("got %q, want leave notice", message)
	}
}

func TestServerRejectsInvalidAndDuplicateNicknames(t *testing.T) {
	_, listener := startTestServer(t)
	first := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, first, "alice")

	invalid := dialTestClient(t, listener.Addr().String())
	if _, err := invalid.Write([]byte("\n")); err != nil {
		t.Fatal(err)
	}
	if message := invalid.readLine(t); message != "ERR invalid nickname\n" {
		t.Fatalf("got %q, want %q", message, "ERR invalid nickname\n")
	}

	duplicate := dialTestClient(t, listener.Addr().String())
	if _, err := duplicate.Write([]byte("alice\n")); err != nil {
		t.Fatal(err)
	}
	if message := duplicate.readLine(t); message != "ERR nickname in use\n" {
		t.Fatalf("got %q, want %q", message, "ERR nickname in use\n")
	}
}

func TestRunClientReportsRejectedNickname(t *testing.T) {
	_, listener := startTestServer(t)
	first := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, first, "alice")

	err := RunClient(listener.Addr().String(), "alice", strings.NewReader(""), &strings.Builder{})
	if err == nil || !strings.Contains(err.Error(), "nickname in use") {
		t.Fatalf("got error %v, want nickname rejection", err)
	}
}

func TestRunClientPromptsAndFormatsIncomingMessagesWithoutLocalEcho(t *testing.T) {
	_, listener := startTestServer(t)
	watcher := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, watcher, "bob")

	input, inputWriter := io.Pipe()
	output := &waitingBuffer{match: "bob < remote message", matched: make(chan struct{})}
	runDone := make(chan error, 1)
	runFinished := false
	go func() { runDone <- RunClient(listener.Addr().String(), "alice", input, output) }()
	t.Cleanup(func() {
		_ = inputWriter.Close()
		if !runFinished {
			<-runDone
		}
	})

	if message := watcher.readLine(t); message != "*** alice joined\n" {
		t.Fatalf("got %q, want alice join notice", message)
	}
	if _, err := io.WriteString(inputWriter, "local message\n"); err != nil {
		t.Fatal(err)
	}
	if message := watcher.readLine(t); message != "alice < local message\n" {
		t.Fatalf("got %q, want locally sent chat message", message)
	}
	if _, err := watcher.Write([]byte("remote message\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-output.matched:
	case <-time.After(2 * time.Second):
		t.Fatal("client did not display the incoming chat message")
	}

	if err := inputWriter.Close(); err != nil {
		t.Fatal(err)
	}
	err := <-runDone
	runFinished = true
	if err != nil {
		t.Fatal(err)
	}
	result := output.String()
	if !strings.HasPrefix(result, "> ") {
		t.Fatalf("client did not print an input prompt: %q", result)
	}
	if !strings.Contains(result, "\r> bob < remote message\n> ") {
		t.Fatalf("incoming message or refreshed prompt was formatted incorrectly: %q", result)
	}
	if strings.Contains(result, "local message") {
		t.Fatalf("client copied its own message to output: %q", result)
	}
}

func TestServerRejectsOversizedLine(t *testing.T) {
	_, listener := startTestServer(t)
	client := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, client, "alice")

	if _, err := client.Write([]byte(strings.Repeat("x", 64*1024) + "\n")); err != nil {
		t.Fatal(err)
	}
	if message := client.readLine(t); message != "ERR line too long\n" {
		t.Fatalf("got %q, want %q", message, "ERR line too long\n")
	}
}

func TestServerRejectsOversizedNickname(t *testing.T) {
	_, listener := startTestServer(t)
	client := dialTestClient(t, listener.Addr().String())
	if _, err := client.Write([]byte(strings.Repeat("a", 64*1024) + "\n")); err != nil {
		t.Fatal(err)
	}
	if message := client.readLine(t); message != "ERR line too long\n" {
		t.Fatalf("got %q, want %q", message, "ERR line too long\n")
	}
}

func TestRunClientReportsOversizedInput(t *testing.T) {
	_, listener := startTestServer(t)
	var output strings.Builder
	err := RunClient(listener.Addr().String(), "alice", strings.NewReader(strings.Repeat("x", 64*1024)+"\n"), &output)
	if err == nil {
		t.Fatal("expected oversized input to be reported")
	}
	if !strings.Contains(output.String(), "ERROR:") {
		t.Fatalf("expected an error message in output, got %q", output.String())
	}
}

func TestServerContinuesBroadcastingAfterDisconnect(t *testing.T) {
	_, listener := startTestServer(t)
	first := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, first, "alice")
	second := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, second, "bob")
	third := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, third, "carol")
	if message := first.readLine(t); message != "*** bob joined\n" {
		t.Fatalf("got %q, want bob join notice", message)
	}
	if message := first.readLine(t); message != "*** carol joined\n" {
		t.Fatalf("got %q, want carol join notice", message)
	}
	if message := second.readLine(t); message != "*** carol joined\n" {
		t.Fatalf("got %q, want carol join notice", message)
	}

	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if message := second.readLine(t); message != "*** alice left\n" {
		t.Fatalf("got %q, want alice leave notice", message)
	}
	if message := third.readLine(t); message != "*** alice left\n" {
		t.Fatalf("got %q, want alice leave notice", message)
	}
	if _, err := second.Write([]byte("still here\n")); err != nil {
		t.Fatal(err)
	}
	if message := third.readLine(t); message != "bob < still here\n" {
		t.Fatalf("got %q, want %q", message, "bob < still here\n")
	}
}

func TestServerCloseClosesConnectedClients(t *testing.T) {
	server, listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	client := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, client, "alice")
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("client connection remained open after server close")
	}
}

func TestRunClientClosesBlockingInputWhenServerDisconnects(t *testing.T) {
	server, listener := startTestServer(t)
	watcher := dialTestClient(t, listener.Addr().String())
	registerTestClient(t, watcher, "watcher")
	input, inputWriter := io.Pipe()
	clientDone := make(chan error, 1)
	go func() {
		clientDone <- RunClient(listener.Addr().String(), "alice", input, &strings.Builder{})
	}()
	if message := watcher.readLine(t); message != "*** alice joined\n" {
		t.Fatalf("got %q, want alice join notice", message)
	}

	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-clientDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("client did not stop after the server disconnected")
	}
	if _, err := input.Read(make([]byte, 1)); err == nil {
		t.Fatal("RunClient left its closable input open")
	}
	_ = inputWriter.Close()
}

func startTestServer(t *testing.T) (*Server, net.Listener) {
	t.Helper()
	server, listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("close server: %v", err)
		}
		if err := <-serveDone; err != nil {
			t.Errorf("serve server: %v", err)
		}
	})
	return server, listener
}

type testClient struct {
	net.Conn
	r *bufio.Reader
}

func (c *testClient) readLine(t *testing.T) string {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	message, err := c.r.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	return message
}

func registerTestClient(t *testing.T, client *testClient, nickname string) {
	t.Helper()
	if _, err := client.Write([]byte(nickname + "\n")); err != nil {
		t.Fatal(err)
	}
	if message := client.readLine(t); message != "OK\n" {
		t.Fatalf("got %q, want OK handshake", message)
	}
	if message := client.readLine(t); message != "*** Welcome, "+nickname+"\n" {
		t.Fatalf("got %q, want welcome message", message)
	}
	message := client.readLine(t)
	if !strings.HasPrefix(message, "*** Online: ") {
		t.Fatalf("got %q, want roster", message)
	}
	count, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(message, "*** Online: ")))
	if err != nil {
		t.Fatalf("invalid roster size in %q: %v", message, err)
	}
	for range count {
		if message := client.readLine(t); !strings.HasPrefix(message, "*** - ") {
			t.Fatalf("got %q, want roster entry", message)
		}
	}
}

func dialTestClient(t *testing.T, address string) *testClient {
	t.Helper()
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	client := &testClient{Conn: conn, r: bufio.NewReader(conn)}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type blockingWriteConn struct {
	writeStarted chan struct{}
	allowWrite   chan struct{}
	writeOnce    sync.Once
	writeCount   int
	written      strings.Builder
}

func (c *blockingWriteConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (c *blockingWriteConn) Close() error                     { return nil }
func (c *blockingWriteConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *blockingWriteConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *blockingWriteConn) SetDeadline(time.Time) error      { return nil }
func (c *blockingWriteConn) SetReadDeadline(time.Time) error  { return nil }
func (c *blockingWriteConn) SetWriteDeadline(time.Time) error { return nil }
func (c *blockingWriteConn) Write(data []byte) (int, error) {
	c.writeOnce.Do(func() { close(c.writeStarted) })
	<-c.allowWrite
	c.writeCount++
	return c.written.Write(data)
}

type waitingBuffer struct {
	mu      sync.Mutex
	buffer  strings.Builder
	match   string
	matched chan struct{}
	once    sync.Once
}

func (b *waitingBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	n, err := b.buffer.Write(data)
	matched := strings.Contains(b.buffer.String(), b.match)
	b.mu.Unlock()
	if matched {
		b.once.Do(func() { close(b.matched) })
	}
	return n, err
}

func (b *waitingBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}
