package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"
)

const listenAddr = ":9000"

type Hub struct {
	mu    sync.RWMutex
	peers map[string]net.Conn
}

func NewHub() *Hub {
	return &Hub{peers: make(map[string]net.Conn)}
}

func (h *Hub) Join(c net.Conn) {
	h.mu.Lock()
	h.peers[c.RemoteAddr().String()] = c
	h.mu.Unlock()
}

func (h *Hub) Leave(c net.Conn) {
	h.mu.Lock()
	delete(h.peers, c.RemoteAddr().String())
	h.mu.Unlock()
}

func (h *Hub) Count() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.peers)
}

func (h *Hub) Notify(skip, text string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for addr, c := range h.peers {
		if addr == skip {
			continue
		}
		fmt.Fprintln(c, text)
	}
}

const helpText = "доступні команди: ECHO <текст>, TIME, MSG <текст>, WHO, QUIT"

func serve(hub *Hub, conn net.Conn) {
	addr := conn.RemoteAddr().String()
	hub.Join(conn)
	log.Printf("+ клієнт %s (активних: %d)", addr, hub.Count())
	hub.Notify(addr, "* приєднався "+addr)

	defer func() {
		hub.Leave(conn)
		conn.Close()
		log.Printf("- клієнт %s відключився", addr)
		hub.Notify("", "* вийшов "+addr)
	}()

	fmt.Fprintln(conn, "Вітаю! "+helpText)
	reader := bufio.NewReader(conn)

	for {
		raw, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		input := strings.TrimSpace(raw)
		if input == "" {
			continue
		}

		cmd, arg, _ := strings.Cut(input, " ")
		switch strings.ToUpper(cmd) {
		case "ECHO":
			fmt.Fprintf(conn, "[ECHO]: %s\n", arg)
		case "TIME":
			fmt.Fprintf(conn, "[TIME]: %s\n", time.Now().Format(time.RFC3339))
		case "MSG", "BROADCAST":
			if arg == "" {
				fmt.Fprintln(conn, "[ERR]: порожнє повідомлення")
				continue
			}
			log.Printf("розсилка від %s: %q", addr, arg)
			hub.Notify(addr, fmt.Sprintf("[%s]: %s", addr, arg))
		case "WHO":
			fmt.Fprintf(conn, "[WHO]: онлайн %d\n", hub.Count())
		case "QUIT", "CLOSE":
			fmt.Fprintln(conn, "До зустрічі!")
			return
		default:
			fmt.Fprintf(conn, "[ERR]: невідома команда %q; %s\n", cmd, helpText)
		}
	}
}

func main() {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("не вдалося відкрити порт: %v", err)
	}
	defer ln.Close()
	log.Printf("TCP-сервер слухає %s", listenAddr)

	hub := NewHub()
	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}
		go serve(hub, conn)
	}
}
