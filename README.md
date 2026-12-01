# FlatChat

FlatChat is a simple, line-oriented chat room that uses TCP. One user creates a room and becomes its host; other users connect with the host's address and port.

## Requirements

- Go 1.27 or newer
- A network connection between participants (for remote users)

## Build

From the project directory, build an executable:

```powershell
go build -o flatchat.exe .
```

You can also run the app directly with `go run .` without building an executable first.

## Start or join a chat

Create a room using the default port, 9000:

```powershell
go run . create alice
```

Or choose a port:

```powershell
go run . create alice 9001
```

The host automatically joins the room. The app prints the port and a `join` command that other users can use. Keep the host process running while the room is in use.

Join from another terminal on the same computer by using the port:

```powershell
go run . join bob 9000
```

Join from another computer by using the host's reachable address and port (replace the example address with the host's IP address or hostname):

```powershell
go run . join bob 192.168.1.25:9000
```

The host may need to allow the chosen TCP port through its firewall. A port by itself connects to `127.0.0.1`, so it is for joining from the same computer; remote users must use `host:port`.

After building, invoke the executable directly instead of using `go run .`, for example:

```powershell
.\flatchat.exe create alice
```

## Chat commands

Type a message at the `>` prompt and press Enter. Messages are sent to the other participants in the room; your own messages are not echoed back to you.

| Command | Description |
| --- | --- |
| `/help` | Show the available commands. |
| `/info` | Show the current participant list. |
| `/nickname <newnick>` | Change your nickname. Nicknames must be unique, contain no whitespace, and be at most 32 bytes. |
| `/exit` | Leave the chat. If used by the host, the hosted room also stops. |

Commands are case-insensitive. Prefix a slash command with an extra slash to send it as a message; for example, `//help` sends `/help` to the room. Messages are single-line.

## Run tests

Run the project's Go tests with:

```powershell
go test ./...
```

## Network and privacy

FlatChat uses plain TCP and does not provide authentication or encryption. Only connect to rooms on networks you trust; anyone who can reach the listening port may be able to join. The host must remain running for the room to stay available.