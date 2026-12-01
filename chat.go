// Package main implements FlatChat's line-oriented TCP chat protocol. A client
// sends its nickname first, then sends one message per line. The /nickname,
// /info, /help, and /exit commands are supported; prefixing a slash command
// with another slash sends it as a chat message. Multiline messages are not
// supported.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
)

const (
	maxLineSize       = 4096
	maxClientLineSize = 2*maxLineSize + 64
	maxNicknameLen    = 32
	maxClients        = 100
	serverReadTimeout = 10 * time.Minute
	clientReadTimeout = 15 * time.Minute
	writeTimeout      = 10 * time.Second
)

// Server accepts chat clients and broadcasts their messages.
type Server struct {
	mu         sync.Mutex
	registerMu sync.Mutex
	clients    map[*chatClient]struct{}
	listener   net.Listener
	closed     bool
	handlers   sync.WaitGroup
	closeOnce  sync.Once
	closeErr   error
}

type chatClient struct {
	conn      net.Conn
	nickname  string
	ready     bool
	writeMu   sync.Mutex
	writer    *bufio.Writer
	closeOnce sync.Once
}

// Listen starts a TCP chat server bound to address.
func Listen(address string) (*Server, net.Listener, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, nil, err
	}

	return &Server{clients: make(map[*chatClient]struct{}), listener: listener}, listener, nil
}

// Serve accepts TCP clients until the listener is closed or an accept error occurs.
func (s *Server) Serve(listener net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if s.listener == nil {
		s.listener = listener
	}
	s.mu.Unlock()

	for {
		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			continue
		}
		s.handlers.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.handlers.Done()
			s.handle(conn)
		}()
	}
}

// Close stops accepting connections and closes all connected clients.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		listener := s.listener
		for client := range s.clients {
			client.close()
		}
		s.clients = make(map[*chatClient]struct{})
		s.mu.Unlock()

		if listener != nil {
			s.closeErr = listener.Close()
			if errors.Is(s.closeErr, net.ErrClosed) {
				s.closeErr = nil
			}
		}
		s.handlers.Wait()
	})
	return s.closeErr
}

func (s *Server) handle(conn net.Conn) {
	var client *chatClient
	defer func() {
		if client != nil {
			s.dropClient(client)
		} else {
			_ = conn.Close()
		}
	}()

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 0, maxLineSize), maxLineSize)
	_ = conn.SetReadDeadline(time.Now().Add(serverReadTimeout))
	if !scanner.Scan() {
		if errors.Is(scanner.Err(), bufio.ErrTooLong) {
			rejectOversizedLine(conn, func() error { return writeLine(conn, "ERR line too long") })
		} else {
			rejectScannerError(conn, scanner.Err())
		}
		return
	}
	nickname, err := validateNickname(scanner.Text())
	if err != nil {
		_ = writeLine(conn, "ERR invalid nickname")
		return
	}

	client = &chatClient{
		conn:     conn,
		nickname: nickname,
		writer:   bufio.NewWriter(conn),
	}
	if err := s.registerClient(client); err != nil {
		client = nil
		return
	}

	for {
		_ = conn.SetReadDeadline(time.Now().Add(serverReadTimeout))
		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				if errors.Is(err, bufio.ErrTooLong) {
					rejectOversizedLine(conn, func() error { return client.sendLine("ERR line too long") })
				} else {
					_ = client.sendLine("ERR could not read input")
				}
			}
			return
		}
		s.processMessage(client, scanner.Text())
	}
}

func (s *Server) registerClient(client *chatClient) error {
	s.registerMu.Lock()
	registrationLocked := true
	defer func() {
		if registrationLocked {
			s.registerMu.Unlock()
		}
	}()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = client.sendLine("ERR server closed")
		return errors.New("server is closed")
	}
	for current := range s.clients {
		if current.nickname == client.nickname {
			s.mu.Unlock()
			_ = client.sendLine("ERR nickname in use")
			return errors.New("nickname is already in use")
		}
	}
	if len(s.clients) >= maxClients {
		s.mu.Unlock()
		_ = client.sendLine("ERR server full")
		return errors.New("server is full")
	}

	s.clients[client] = struct{}{}
	welcome := append([]string{"OK", "*** Welcome, " + client.nickname}, s.rosterLinesLocked(client)...)
	s.mu.Unlock()

	if err := client.sendLines(welcome); err != nil {
		s.dropClient(client)
		return err
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("server is closed")
	}
	if _, connected := s.clients[client]; !connected {
		s.mu.Unlock()
		return errors.New("client disconnected during registration")
	}
	client.ready = true
	clients := make([]*chatClient, 0, len(s.clients)-1)
	for current := range s.clients {
		if current != client && current.ready {
			clients = append(clients, current)
		}
	}
	s.mu.Unlock()
	s.registerMu.Unlock()
	registrationLocked = false
	s.notifyClients(clients, "*** "+client.nickname+" joined")
	return nil
}

func (s *Server) rosterLinesLocked(including *chatClient) []string {
	nicknames := make([]string, 0, len(s.clients))
	for client := range s.clients {
		if client.ready || client == including {
			nicknames = append(nicknames, client.nickname)
		}
	}
	sort.Strings(nicknames)

	lines := make([]string, 0, len(nicknames)+1)
	lines = append(lines, fmt.Sprintf("*** Online: %d", len(nicknames)))
	for _, nickname := range nicknames {
		lines = append(lines, "*** - "+nickname)
	}
	return lines
}

func (s *Server) broadcast(sender *chatClient, message string) {
	s.mu.Lock()
	nickname := sender.nickname
	clients := make([]*chatClient, 0, len(s.clients))
	for client := range s.clients {
		if client != sender && client.ready {
			clients = append(clients, client)
		}
	}
	s.mu.Unlock()

	formattedMessage := nickname + " < " + message
	s.notifyClients(clients, formattedMessage)
}

func (s *Server) processMessage(sender *chatClient, message string) {
	if strings.HasPrefix(message, "//") {
		s.broadcast(sender, message[1:])
		return
	}
	if strings.HasPrefix(message, "/") {
		s.handleCommand(sender, message)
		return
	}
	s.broadcast(sender, message)
}

func (s *Server) handleCommand(sender *chatClient, command string) {
	fields := strings.Fields(command)
	if len(fields) == 0 {
		return
	}

	switch strings.ToLower(fields[0]) {
	case "/info":
		if len(fields) != 1 {
			s.sendClientLines(sender, []string{"ERR usage: /info"})
			return
		}

		s.mu.Lock()
		if _, connected := s.clients[sender]; !connected {
			s.mu.Unlock()
			return
		}
		lines := s.rosterLinesLocked(nil)
		s.mu.Unlock()
		s.sendClientLines(sender, lines)

	case "/help":
		if len(fields) != 1 {
			s.sendClientLines(sender, []string{"ERR usage: /help"})
			return
		}
		s.sendClientLines(sender, []string{"*** Commands: /help, /info, /nickname <newnick>, /exit"})

	case "/exit":
		if len(fields) != 1 {
			s.sendClientLines(sender, []string{"ERR usage: /exit"})
			return
		}
		s.sendClientLines(sender, []string{"*** You have left the chat"})
		sender.close()

	case "/nickname":
		if len(fields) != 2 {
			s.sendClientLines(sender, []string{"ERR usage: /nickname <newnick>"})
			return
		}
		nickname, err := validateNickname(fields[1])
		if err != nil {
			s.sendClientLines(sender, []string{"ERR " + err.Error()})
			return
		}

		s.mu.Lock()
		if _, connected := s.clients[sender]; !connected {
			s.mu.Unlock()
			return
		}
		for client := range s.clients {
			if client != sender && client.nickname == nickname {
				s.mu.Unlock()
				s.sendClientLines(sender, []string{"ERR nickname in use"})
				return
			}
		}
		oldNickname := sender.nickname
		if oldNickname == nickname {
			s.mu.Unlock()
			s.sendClientLines(sender, []string{"*** Nickname unchanged: " + nickname})
			return
		}
		sender.nickname = nickname
		clients := make([]*chatClient, 0, len(s.clients)-1)
		for client := range s.clients {
			if client != sender && client.ready {
				clients = append(clients, client)
			}
		}
		s.mu.Unlock()

		s.sendClientLines(sender, []string{"*** You are now known as " + nickname})
		s.notifyClients(clients, "*** "+oldNickname+" is now known as "+nickname)

	default:
		s.sendClientLines(sender, []string{"ERR unknown command: " + fields[0]})
	}
}

func (s *Server) sendClientLines(client *chatClient, lines []string) {
	if err := client.sendLines(lines); err != nil {
		s.dropClient(client)
	}
}

func (s *Server) notifyClients(clients []*chatClient, message string) {
	for _, client := range clients {
		if err := client.sendLine(message); err != nil {
			s.dropClient(client)
		}
	}
}

func (s *Server) dropClient(client *chatClient) {
	s.mu.Lock()
	_, connected := s.clients[client]
	wasReady := connected && client.ready
	nickname := client.nickname
	delete(s.clients, client)
	client.ready = false
	clients := make([]*chatClient, 0, len(s.clients))
	if wasReady {
		for current := range s.clients {
			if current.ready {
				clients = append(clients, current)
			}
		}
	}
	s.mu.Unlock()
	client.close()
	if wasReady {
		s.notifyClients(clients, "*** "+nickname+" left")
	}
}

func (c *chatClient) sendLine(line string) error {
	return c.sendLines([]string{line})
}

func (c *chatClient) sendLines(lines []string) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	for _, line := range lines {
		if _, err := c.writer.WriteString(line); err != nil {
			return err
		}
		if err := c.writer.WriteByte('\n'); err != nil {
			return err
		}
	}
	return c.writer.Flush()
}

func (c *chatClient) close() {
	c.closeOnce.Do(func() { _ = c.conn.Close() })
}

func writeLine(conn net.Conn, line string) error {
	_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	// net.Conn.Write follows io.Writer's contract and reports short writes as errors.
	_, err := io.WriteString(conn, line+"\n")
	return err
}

func rejectScannerError(conn net.Conn, err error) {
	if err == nil {
		return
	}
	_ = writeLine(conn, "ERR could not read nickname")
}

func rejectOversizedLine(conn net.Conn, send func() error) {
	_ = send()
	_ = conn.SetReadDeadline(time.Now().Add(250 * time.Millisecond))
	reader := bufio.NewReaderSize(conn, maxLineSize)
	for {
		_, err := reader.ReadSlice('\n')
		if !errors.Is(err, bufio.ErrBufferFull) {
			return
		}
	}
}

// RunClient connects to a chat server and relays input and output. Its prompt
// assumes terminal echo, so redirected output may contain repeated prompts.
// An incoming message redraws the prompt with a carriage return and may overwrite
// text the user has typed but not submitted. Once input scanning starts, RunClient
// closes input on exit if it implements io.Closer; other blocking readers must be
// released by the caller. The client waits 15 minutes for server output, longer
// than the server's 10-minute idle timeout.
func RunClient(address, nickname string, input io.Reader, output io.Writer) error {
	return runClient(context.Background(), address, nickname, input, output)
}

func runClient(ctx context.Context, address, nickname string, input io.Reader, output io.Writer) error {
	nickname, err := validateNickname(nickname)
	if err != nil {
		return err
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()

	if err := writeLine(conn, nickname); err != nil {
		return err
	}
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 0, maxClientLineSize), maxClientLineSize)
	_ = conn.SetReadDeadline(time.Now().Add(writeTimeout))
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return fmt.Errorf("read nickname handshake: %w", err)
		}
		return errors.New("server closed connection during nickname handshake")
	}
	response := scanner.Text()
	if after, ok := strings.CutPrefix(response, "ERR "); ok {
		return fmt.Errorf("server rejected nickname: %s", after)
	}
	if response != "OK" {
		return fmt.Errorf("unexpected nickname handshake response %q", response)
	}

	done := make(chan struct{})
	var outputMu sync.Mutex
	if err := writeOutput(&outputMu, output, "> "); err != nil {
		return err
	}

	inputDone := make(chan error, 1)
	inputFinished := make(chan struct{})
	go func() {
		defer close(inputFinished)
		inputScanner := bufio.NewScanner(input)
		inputScanner.Buffer(make([]byte, 0, maxLineSize), maxLineSize)
		var inputErr error
		for inputScanner.Scan() {
			select {
			case <-done:
				inputDone <- nil
				return
			default:
			}
			if err := writeLine(conn, inputScanner.Text()); err != nil {
				inputErr = err
				break
			}
			_ = conn.SetReadDeadline(time.Now().Add(clientReadTimeout))
			if err := writeOutput(&outputMu, output, "> "); err != nil {
				inputErr = err
				break
			}
		}
		if inputErr == nil {
			inputErr = inputScanner.Err()
		}
		errorReported := inputErr != nil
		if errorReported {
			inputDone <- inputErr
		}
		if writeCloser, ok := conn.(interface{ CloseWrite() error }); ok {
			if err := writeCloser.CloseWrite(); inputErr == nil && err != nil {
				inputErr = err
			}
		}
		if !errorReported {
			inputDone <- inputErr
		}
	}()

	readDone := make(chan error, 1)
	readerFinished := make(chan struct{})
	go func() {
		defer close(readerFinished)
		for {
			_ = conn.SetReadDeadline(time.Now().Add(clientReadTimeout))
			if !scanner.Scan() {
				readDone <- scanner.Err()
				return
			}
			if err := writeOutput(&outputMu, output, "\r> %s\n> ", scanner.Text()); err != nil {
				readDone <- err
				return
			}
		}
	}()
	defer func() {
		close(done)
		_ = conn.Close()
		if closer, ok := input.(io.Closer); ok {
			select {
			case <-inputFinished:
			default:
				_ = closer.Close()
				<-inputFinished
			}
		}
		<-readerFinished
	}()

	for {
		select {
		case err := <-readDone:
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, bufio.ErrTooLong) {
				return fmt.Errorf("server line exceeds %d bytes", maxClientLineSize)
			}
			return err
		case err := <-inputDone:
			inputDone = nil
			if err != nil {
				message := fmt.Sprintf("ERROR: could not read or send input: %v", err)
				if errors.Is(err, bufio.ErrTooLong) {
					message = fmt.Sprintf("ERROR: input line exceeds %d bytes", maxLineSize)
				}
				_ = writeOutput(&outputMu, output, "%s\n", message)
				return fmt.Errorf("input line processing failed: %w", err)
			}
		case <-ctx.Done():
			return nil
		}
	}
}

func writeOutput(mu *sync.Mutex, output io.Writer, format string, args ...any) error {
	mu.Lock()
	defer mu.Unlock()
	_, err := fmt.Fprintf(output, format, args...)
	return err
}

func validateNickname(nickname string) (string, error) {
	if strings.ContainsAny(nickname, "\r\n") {
		return "", errors.New("username must not contain newlines")
	}
	if strings.TrimSpace(nickname) == "" {
		return "", errors.New("username must not be empty")
	}
	if strings.IndexFunc(nickname, unicode.IsSpace) >= 0 {
		return "", errors.New("username must not contain whitespace")
	}
	if len(nickname) > maxNicknameLen {
		return "", fmt.Errorf("username must be at most %d bytes", maxNicknameLen)
	}
	return nickname, nil
}
