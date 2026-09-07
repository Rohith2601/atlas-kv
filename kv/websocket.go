package kv

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const wsMagicGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// WSConn is a minimal, zero-dependency RFC 6455 WebSocket connection.
type WSConn struct {
	conn    net.Conn
	writeMu sync.Mutex
	closed  bool
}

// UpgradeWebSocket performs the RFC 6455 WebSocket handshake and returns a WSConn.
func UpgradeWebSocket(w http.ResponseWriter, r *http.Request) (*WSConn, error) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return nil, errors.New("expected Upgrade: websocket")
	}

	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		return nil, errors.New("missing Sec-WebSocket-Key header")
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		return nil, errors.New("http.Hijacker unsupported by webserver")
	}

	conn, buf, err := hj.Hijack()
	if err != nil {
		return nil, fmt.Errorf("hijack failed: %w", err)
	}

	h := sha1.New()
	h.Write([]byte(key + wsMagicGUID))
	acceptKey := base64.StdEncoding.EncodeToString(h.Sum(nil))

	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + acceptKey + "\r\n\r\n"

	if _, err := buf.WriteString(resp); err != nil {
		conn.Close()
		return nil, err
	}
	if err := buf.Flush(); err != nil {
		conn.Close()
		return nil, err
	}

	ws := &WSConn{conn: conn}

	// Read loop to handle client pings and close frames
	go ws.readLoop()

	return ws, nil
}

func (ws *WSConn) readLoop() {
	defer ws.Close()

	header := make([]byte, 2)
	for {
		if _, err := io.ReadFull(ws.conn, header); err != nil {
			return
		}

		opcode := header[0] & 0x0F
		masked := (header[1] & 0x80) != 0
		payloadLen := uint64(header[1] & 0x7F)

		if payloadLen == 126 {
			extLen := make([]byte, 2)
			if _, err := io.ReadFull(ws.conn, extLen); err != nil {
				return
			}
			payloadLen = uint64(binary.BigEndian.Uint16(extLen))
		} else if payloadLen == 127 {
			extLen := make([]byte, 8)
			if _, err := io.ReadFull(ws.conn, extLen); err != nil {
				return
			}
			payloadLen = binary.BigEndian.Uint64(extLen)
		}

		var maskKey []byte
		if masked {
			maskKey = make([]byte, 4)
			if _, err := io.ReadFull(ws.conn, maskKey); err != nil {
				return
			}
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(ws.conn, payload); err != nil {
			return
		}

		if masked {
			for i := uint64(0); i < payloadLen; i++ {
				payload[i] ^= maskKey[i%4]
			}
		}

		switch opcode {
		case 0x8: // Close
			_ = ws.writeFrame(0x8, nil)
			return
		case 0x9: // Ping
			_ = ws.writeFrame(0xA, payload) // Pong
		}
	}
}

// WriteJSON sends a JSON payload as an unmasked text frame.
func (ws *WSConn) WriteJSON(v interface{}) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return ws.WriteText(string(data))
}

// WriteText sends a text frame (opcode 0x1).
func (ws *WSConn) WriteText(text string) error {
	return ws.writeFrame(0x1, []byte(text))
}

func (ws *WSConn) writeFrame(opcode byte, data []byte) error {
	ws.writeMu.Lock()
	defer ws.writeMu.Unlock()

	if ws.closed {
		return errors.New("connection closed")
	}

	length := len(data)
	var header []byte

	if length <= 125 {
		header = []byte{0x80 | (opcode & 0x0F), byte(length)}
	} else if length <= 65535 {
		header = make([]byte, 4)
		header[0] = 0x80 | (opcode & 0x0F)
		header[1] = 126
		binary.BigEndian.PutUint16(header[2:], uint16(length))
	} else {
		header = make([]byte, 10)
		header[0] = 0x80 | (opcode & 0x0F)
		header[1] = 127
		binary.BigEndian.PutUint64(header[2:], uint64(length))
	}

	frame := append(header, data...)
	ws.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := ws.conn.Write(frame)
	return err
}

// Close closes the underlying network connection.
func (ws *WSConn) Close() error {
	ws.writeMu.Lock()
	defer ws.writeMu.Unlock()
	if ws.closed {
		return nil
	}
	ws.closed = true
	return ws.conn.Close()
}

// WSHub broadcasts events to registered WebSocket clients.
type WSHub struct {
	mu      sync.RWMutex
	clients map[*WSConn]bool
}

// NewWSHub creates a new WebSocket hub.
func NewWSHub() *WSHub {
	return &WSHub{
		clients: make(map[*WSConn]bool),
	}
}

// Register adds a connection to the hub.
func (h *WSHub) Register(c *WSConn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[c] = true
}

// Unregister removes a connection from the hub.
func (h *WSHub) Unregister(c *WSConn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.clients, c)
	_ = c.Close()
}

// BroadcastJSON sends a JSON object to all active clients.
func (h *WSHub) BroadcastJSON(v interface{}) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for client := range h.clients {
		if err := client.WriteJSON(v); err != nil {
			delete(h.clients, client)
			_ = client.Close()
		}
	}
}
