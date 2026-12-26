package streamproxy

import (
	"encoding/binary"
	"errors"
)

// rfbFilter reads what a VNC viewer sends (RFC 6143) and lets through only
// what a viewer needs in order to watch: the handshake, the pixel format,
// the encodings and requests for updates. Keys, the pointer and the
// clipboard are dropped. Bytes arrive in pieces of any size; the filter
// keeps its place between them.
//
// A message the filter cannot measure ends the connection: after it the
// stream cannot be followed, and guessing would let input through.
type rfbFilter struct {
	phase rfbPhase
	// buf holds the start of a message whose length is not yet known.
	buf []byte
	// skip and pass count bytes of the current message still to drop or
	// to forward.
	skip, pass int
}

type rfbPhase int

const (
	rfbVersion  rfbPhase = iota // 12 bytes: "RFB 003.008\n"
	rfbSecurity                 // 1 byte: the security type chosen
	rfbInit                     // 1 byte: ClientInit
	rfbMessages
)

var errRFB = errors.New("streamproxy: the viewer sent something a view-only connection does not carry")

// Client messages.
const (
	rfbSetPixelFormat           = 0
	rfbSetEncodings             = 2
	rfbFramebufferUpdateRequest = 3
	rfbKeyEvent                 = 4
	rfbPointerEvent             = 5
	rfbClientCutText            = 6
	rfbEnableContinuousUpdates  = 150
	rfbClientFence              = 248
	rfbSetDesktopSize           = 251
	rfbQEMU                     = 255
)

// maxRFBVariable bounds the variable part of a message.
const maxRFBVariable = 1 << 20

// filter returns the bytes of in that go on to the sandbox.
func (f *rfbFilter) filter(in []byte) ([]byte, error) {
	out := make([]byte, 0, len(in))
	for len(in) > 0 {
		// The rest of a message already measured.
		if f.skip > 0 {
			n := min(f.skip, len(in))
			f.skip -= n
			in = in[n:]
			continue
		}
		if f.pass > 0 {
			n := min(f.pass, len(in))
			f.pass -= n
			out = append(out, in[:n]...)
			in = in[n:]
			continue
		}
		f.buf = append(f.buf, in[0])
		in = in[1:]
		forward, drop, done, err := f.measure()
		if err != nil {
			return nil, err
		}
		if !done {
			continue
		}
		if !drop {
			out = append(out, f.buf...)
		}
		f.buf = f.buf[:0]
		if drop {
			f.skip = forward
		} else {
			f.pass = forward
		}
	}
	return out, nil
}

// measure looks at the start of a message in f.buf. done is whether enough
// of it is there to know its length; rest is how many more bytes belong to
// it, and drop whether it, with them, is kept from the sandbox.
func (f *rfbFilter) measure() (rest int, drop, done bool, err error) {
	b := f.buf
	switch f.phase {
	case rfbVersion:
		if len(b) < 12 {
			return 0, false, false, nil
		}
		// In 3.3 the server picks the security type and the client says
		// nothing, so its messages would be measured wrongly from here.
		if v := string(b); v != "RFB 003.008\n" && v != "RFB 003.007\n" {
			return 0, false, false, errRFB
		}
		f.phase = rfbSecurity
		return 0, false, true, nil
	case rfbSecurity:
		// Only "None": any other type has a client part of its own. The
		// sandbox's VNC server listens on localhost without a password.
		if b[0] != 1 {
			return 0, false, false, errRFB
		}
		f.phase = rfbInit
		return 0, false, true, nil
	case rfbInit:
		// Shared, whatever the viewer asked for: an exclusive connection
		// would have the server drop the other viewers.
		b[0] = 1
		f.phase = rfbMessages
		return 0, false, true, nil
	}
	variable := func(header int, length func([]byte) int) (int, bool, error) {
		if len(b) < header {
			return 0, false, nil
		}
		n := length(b)
		if n < 0 || n > maxRFBVariable {
			return 0, false, errRFB
		}
		return n, true, nil
	}
	switch b[0] {
	case rfbSetPixelFormat:
		return 19, false, true, nil
	case rfbSetEncodings:
		rest, done, err = variable(4, func(b []byte) int { return 4 * int(binary.BigEndian.Uint16(b[2:4])) })
		return rest, false, done, err
	case rfbFramebufferUpdateRequest:
		return 9, false, true, nil
	case rfbEnableContinuousUpdates:
		return 9, false, true, nil
	case rfbClientFence:
		rest, done, err = variable(9, func(b []byte) int { return int(b[8]) })
		return rest, false, done, err
	case rfbKeyEvent:
		return 7, true, true, nil
	case rfbPointerEvent:
		return 5, true, true, nil
	case rfbClientCutText:
		// A negative length announces the extended clipboard, whose
		// payload is as long as its absolute value.
		rest, done, err = variable(8, func(b []byte) int {
			n := int(int32(binary.BigEndian.Uint32(b[4:8])))
			if n < 0 {
				n = -n
			}
			return n
		})
		return rest, true, done, err
	case rfbSetDesktopSize:
		// Resizes the sandbox's screen: not a viewer's to do.
		rest, done, err = variable(8, func(b []byte) int { return 16 * int(b[6]) })
		return rest, true, done, err
	case rfbQEMU:
		if len(b) < 2 {
			return 0, false, false, nil
		}
		if b[1] != 0 { // 0 is the extended key event; nothing else is known
			return 0, false, false, errRFB
		}
		return 10, true, true, nil
	}
	return 0, false, false, errRFB
}
