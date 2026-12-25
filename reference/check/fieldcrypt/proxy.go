package main

import (
	"io"
	"net"
	"sync"
)

// proxy passes connections on to Vault. Its job maps the name of Vault to the
// address on which the proxy listens, and it reaches Vault under the longer
// name, so the program can take Vault away from its own process alone.
type proxy struct {
	mu       sync.Mutex
	listener net.Listener
	conns    []net.Conn
}

func (p *proxy) start() error {
	listener, err := net.Listen("tcp", "127.0.0.1:8200")
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.listener = listener
	p.mu.Unlock()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go p.pass(conn)
		}
	}()
	return nil
}

func (p *proxy) pass(conn net.Conn) {
	defer conn.Close()
	server, err := net.Dial("tcp", vaultAddress)
	if err != nil {
		return
	}
	defer server.Close()
	p.mu.Lock()
	p.conns = append(p.conns, conn, server)
	p.mu.Unlock()
	go io.Copy(server, conn)
	io.Copy(conn, server)
}

func (p *proxy) stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.listener.Close()
	for _, conn := range p.conns {
		conn.Close()
	}
	p.conns = nil
}
