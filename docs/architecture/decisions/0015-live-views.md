# 0015: Live views are declared by the profile, and the terminal is a record

## Context

The orchestrator has no route into a sandbox, so it cannot ask one what there is to watch. Hands runs commands on pipes, not on a pseudo-terminal: `run_command` returns stdout, stderr and an exit code separately, and a PTY would merge the streams and change how programs behave.

## Decision

- **A profile declares its views** in `spec.sandbox.liveViews`, published as `capabilities.custom.liveViews`. A session has one view per declared kind that the deployment serves. Views become `active` when the sandbox attaches and `closed` when the session gives it up; a view keeps its id for the session's whole life.
- **`ACTIVITY_SNAPSHOT` (`live_view`) is written at the start of the first run after a view became active**, with `messageId` equal to the view id. `view.updated` goes to the fleet feed on every change.
- **`terminal_pty` shows a record of `run_command`**: each command line, then its output as it is produced, with a 256 KiB scrollback, which starts at a whole line once older output has been dropped. No PTY exists, so the size is a fixed 120×40 and no `exit` message is sent.
- **`vnc` is TigerVNC's `Xvnc`** in the `hands-desktop` image, on localhost without a password. Hands bridges it to a WebSocket on the view port.
- **View-only is enforced in the stream proxy**, never in the sandbox: it parses the viewer's RFB stream and forwards the handshake, `SetPixelFormat`, `SetEncodings`, `FramebufferUpdateRequest` and the two flow-control messages noVNC uses with TigerVNC, and sets the shared flag of `ClientInit`. Keys, pointer, clipboard and `SetDesktopSize` are dropped. Anything it cannot measure, including RFB 3.3 and any security type but `None`, closes the connection. For a terminal it forwards nothing.
- **The viewer token is a JWT signed with Ed25519.** The proxy accepts `EdDSA` only and several public keys at once. It is checked when the connection starts and bounds only that.

## Consequences

- No tool call has to be recognised in the ACP stream to register a view, and a view exists before the agent does anything.
- A terminal view shows nothing for a read-only profile, and nothing an agent runs outside `run_command`.
- A viewer stays connected after its token expires, until the sandbox goes away. Ending a session ends its views.
- The sandbox's view port authenticates nobody. The network policy admits only the sandbox router there.
