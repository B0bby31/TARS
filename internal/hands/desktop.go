package hands

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Desktop is the screen of a graphical sandbox: an X server that is also a
// VNC server (TigerVNC's Xvnc), and a window manager on it. The VNC server
// listens on localhost without a password; the only way to it from outside
// the pod is the view port, which the stream proxy fronts.
type Desktop struct {
	// Display is the X display, such as ":1".
	Display string
	// Geometry is the screen's size, such as "1280x800".
	Geometry string
	// Port is the VNC port on localhost.
	Port int
	// Session is the command run on the display once it is up, usually a
	// window manager. Empty, nothing is run.
	Session string
	Logger  *slog.Logger
}

// Addr is where the VNC server listens.
func (d Desktop) Addr() string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(d.Port)) }

// Size parses Geometry.
func (d Desktop) Size() (width, height int, err error) {
	w, h, ok := strings.Cut(d.Geometry, "x")
	width, err1 := strconv.Atoi(w)
	height, err2 := strconv.Atoi(h)
	if !ok || err1 != nil || err2 != nil || width < 320 || height < 200 || width > 4096 || height > 4096 {
		return 0, 0, fmt.Errorf("HANDS_DESKTOP_GEOMETRY %q is not a screen size", d.Geometry)
	}
	return width, height, nil
}

// Run keeps the desktop up until ctx is done: a server or a session that
// exits is started again.
func (d Desktop) Run(ctx context.Context) {
	keep := func(name string, args ...string) {
		for ctx.Err() == nil {
			cmd := exec.CommandContext(ctx, name, args...)
			cmd.Env = append(os.Environ(), "DISPLAY="+d.Display)
			cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
			cmd.WaitDelay = 5 * time.Second
			err := cmd.Run()
			if ctx.Err() != nil {
				return
			}
			d.Logger.Warn("desktop process exited; starting it again", "command", name, "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
	go keep("Xvnc", d.Display,
		"-geometry", d.Geometry, "-depth", "24",
		"-rfbport", strconv.Itoa(d.Port), "-localhost",
		// No password: nothing but this pod reaches the port, and what a
		// viewer may send is filtered before it gets here.
		"-SecurityTypes", "None",
		"-AlwaysShared",
		// A viewer does not get to resize the agent's screen.
		"-AcceptSetDesktopSize=0",
		"-nolisten", "tcp")
	if d.Session == "" {
		return
	}
	// The session needs the display to be there.
	for ctx.Err() == nil {
		if conn, err := net.DialTimeout("tcp", d.Addr(), time.Second); err == nil {
			conn.Close()
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
	go keep("/bin/sh", "-c", d.Session)
}
