package streamproxy

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"testing"
)

func be16(v int) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }
func be32(v int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(int32(v))) }

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

var (
	rfbHello     = cat([]byte("RFB 003.008\n"), []byte{1}, []byte{1})
	pixelFormat  = cat([]byte{rfbSetPixelFormat, 0, 0, 0}, bytes.Repeat([]byte{7}, 16))
	encodings    = cat([]byte{rfbSetEncodings, 0}, be16(3), be32(0), be32(1), be32(-223))
	updateReq    = cat([]byte{rfbFramebufferUpdateRequest, 1}, be16(0), be16(0), be16(1280), be16(800))
	continuous   = cat([]byte{rfbEnableContinuousUpdates, 1}, be16(0), be16(0), be16(1280), be16(800))
	fence        = cat([]byte{rfbClientFence, 0, 0, 0}, be32(1), []byte{4}, []byte("abcd"))
	keyEvent     = cat([]byte{rfbKeyEvent, 1, 0, 0}, be32(0x61))
	pointerEvent = cat([]byte{rfbPointerEvent, 1}, be16(10), be16(20))
	cutText      = cat([]byte{rfbClientCutText, 0, 0, 0}, be32(5), []byte("rm -r"))
	// The extended clipboard: a negative length, and a payload that looks
	// like a run of pointer events if it is measured wrongly.
	extendedCut = cat([]byte{rfbClientCutText, 0, 0, 0}, be32(-6), bytes.Repeat([]byte{rfbKeyEvent}, 6))
	desktopSize = cat([]byte{rfbSetDesktopSize, 0}, be16(640), be16(480), []byte{1, 0}, bytes.Repeat([]byte{9}, 16))
	qemuKey     = cat([]byte{rfbQEMU, 0}, be16(1), be32(0x61), be32(0x1e))
)

// TestRFBFilter: what a viewer needs passes, byte for byte; input does not,
// however the stream is cut into frames.
func TestRFBFilter(t *testing.T) {
	stream := cat(rfbHello, pixelFormat, keyEvent, encodings, pointerEvent, updateReq, cutText, continuous,
		extendedCut, fence, desktopSize, qemuKey, updateReq, keyEvent, keyEvent, updateReq)
	want := cat(rfbHello, pixelFormat, encodings, updateReq, continuous, fence, updateReq, updateReq)

	whole := &rfbFilter{}
	got, err := whole.filter(stream)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("in one piece: %v\n got %x\nwant %x", err, got, want)
	}
	single := &rfbFilter{}
	got = nil
	for _, b := range stream {
		out, err := single.filter([]byte{b})
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, out...)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("byte by byte:\n got %x\nwant %x", got, want)
	}
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 200; round++ {
		f, rest := &rfbFilter{}, stream
		got = nil
		for len(rest) > 0 {
			n := 1 + rng.Intn(min(len(rest), 40))
			out, err := f.filter(rest[:n])
			if err != nil {
				t.Fatal(err)
			}
			got, rest = append(got, out...), rest[n:]
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("round %d:\n got %x\nwant %x", round, got, want)
		}
	}
}

// TestRFBFilterSharesTheScreen: a viewer that asks for the screen to itself
// is passed on as one that shares it.
func TestRFBFilterSharesTheScreen(t *testing.T) {
	exclusive := cat([]byte("RFB 003.008\n"), []byte{1}, []byte{0}, updateReq)
	for _, cut := range []int{len(exclusive), 13, 14} {
		f := &rfbFilter{}
		got, err := f.filter(exclusive[:cut])
		if err != nil {
			t.Fatal(err)
		}
		rest, err := f.filter(exclusive[cut:])
		if err != nil {
			t.Fatal(err)
		}
		if got = append(got, rest...); !bytes.Equal(got, cat(rfbHello, updateReq)) {
			t.Fatalf("cut at %d: passed %x", cut, got)
		}
	}
}

// TestRFBFilterFailsClosed: what cannot be measured ends the connection.
func TestRFBFilterFailsClosed(t *testing.T) {
	for name, stream := range map[string][]byte{
		"protocol 3.3":            []byte("RFB 003.003\n"),
		"not RFB":                 []byte("GET / HTTP/1.1\r\n\r\n"),
		"VNC authentication":      cat([]byte("RFB 003.008\n"), []byte{2}),
		"an unknown message":      cat(rfbHello, []byte{42, 0, 0, 0}),
		"an unknown QEMU message": cat(rfbHello, []byte{rfbQEMU, 1}),
		"a clipboard too large":   cat(rfbHello, []byte{rfbClientCutText, 0, 0, 0}, be32(maxRFBVariable+1)),
		"the smallest length":     cat(rfbHello, []byte{rfbClientCutText, 0, 0, 0}, []byte{0x80, 0, 0, 0}),
	} {
		f := &rfbFilter{}
		if out, err := f.filter(stream); err == nil {
			t.Errorf("%s: passed %x", name, out)
		}
	}
}
