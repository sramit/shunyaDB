// Package client talks to a ShunyaDB server.
//
// Every request and reply is a frame: a 4-byte little-endian length, then that many
// bytes. A request is the command and its arguments separated by spaces, so keys and
// values can't contain whitespace.
//
// A Client holds one connection and is safe for concurrent use: calls take turns on
// that connection.
package client

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
)

const maxMessageSize = 64 << 20

type Client struct {
	mu       sync.Mutex
	conn     net.Conn
	readBuff []byte
	header   [4]byte
}

type Entry struct {
	Key, Value []byte
}

var space = []byte(" ")

func Dial(addr string) (*Client, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Client{
		conn:     conn,
		readBuff: make([]byte, 0, 1024),
	}, nil
}

func (client *Client) Close() error {
	return client.conn.Close()
}

// Get returns the value for key, or nil if the key doesn't exist.
func (client *Client) Get(key []byte) ([]byte, error) {
	client.mu.Lock()
	defer client.mu.Unlock()

	reply, err := client.roundTrip([]byte("get"), key)
	if err != nil {
		return nil, err
	}
	if string(reply) == "(nil)" {
		return nil, nil
	}
	return bytes.Clone(reply), nil
}

func (client *Client) Set(key []byte, value []byte) error {
	client.mu.Lock()
	defer client.mu.Unlock()

	reply, err := client.roundTrip([]byte("set"), key, value)
	if err != nil {
		return err
	}
	return expectOK(reply)
}

func (client *Client) Del(key []byte) error {
	client.mu.Lock()
	defer client.mu.Unlock()

	reply, err := client.roundTrip([]byte("del"), key)
	if err != nil {
		return err
	}
	return expectOK(reply)
}

func (client *Client) Range(start, end []byte, limit int) (entries []Entry, next []byte, err error) {
	client.mu.Lock()
	defer client.mu.Unlock()

	parts := [][]byte{[]byte("range"), start}
	if end != nil {
		parts = append(parts, end)
	}
	parts = append(parts, []byte(strconv.Itoa(limit)))

	reply, err := client.roundTrip(parts...)
	if err != nil {
		return nil, nil, err
	}
	return parseRange(reply)
}

func (client *Client) roundTrip(parts ...[]byte) ([]byte, error) {
	size := len(parts) - 1 // the spaces between parts
	bufs := make(net.Buffers, 0, 1+2*len(parts))
	bufs = append(bufs, client.header[:])
	for i, part := range parts {
		if i > 0 {
			bufs = append(bufs, space)
		}
		bufs = append(bufs, part)
		size += len(part)
	}
	binary.LittleEndian.PutUint32(client.header[:], uint32(size))
	if _, err := bufs.WriteTo(client.conn); err != nil {
		return nil, err
	}

	reply, err := client.readRespFromConn()
	if err != nil {
		return nil, err
	}
	if bytes.HasPrefix(reply, []byte("ERR ")) || string(reply) == "command failed" {
		return nil, errors.New(string(reply))
	}
	return reply, nil
}

func (client *Client) readRespFromConn() ([]byte, error) {
	if _, err := io.ReadFull(client.conn, client.header[:]); err != nil {
		return nil, err
	}
	frameSize := binary.LittleEndian.Uint32(client.header[:])
	if frameSize > maxMessageSize {
		return nil, fmt.Errorf("reply of %d bytes is larger than the %d-byte limit", frameSize, maxMessageSize)
	}

	if cap(client.readBuff) < int(frameSize) {
		client.readBuff = make([]byte, frameSize)
	}
	client.readBuff = client.readBuff[:frameSize]

	if _, err := io.ReadFull(client.conn, client.readBuff); err != nil {
		return nil, err
	}
	return client.readBuff, nil
}

func expectOK(reply []byte) error {
	if string(reply) != "OK" {
		return fmt.Errorf("unexpected reply %q", reply)
	}
	return nil
}

func parseRange(reply []byte) (entries []Entry, next []byte, err error) {
	lines := bytes.Split(bytes.TrimSuffix(reply, []byte("\n")), []byte("\n"))
	last := lines[len(lines)-1]
	switch {
	case string(last) == "END":
	case bytes.HasPrefix(last, []byte("NEXT ")):
		next = bytes.Clone(last[len("NEXT "):])
	default:
		return nil, nil, fmt.Errorf("unexpected end of range reply %q", last)
	}

	for _, line := range lines[:len(lines)-1] {
		key, value, ok := bytes.Cut(line, space)
		if !ok {
			return nil, nil, fmt.Errorf("unexpected range entry %q", line)
		}
		entries = append(entries, Entry{Key: bytes.Clone(key), Value: bytes.Clone(value)})
	}
	return entries, next, nil
}
