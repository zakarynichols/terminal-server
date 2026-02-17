package hub

import (
	"github.com/gorilla/websocket"
)

const (
	historySize = 64 * 1024
)

type Client struct {
	Conn *websocket.Conn
	Send chan []byte
}

type Hub struct {
	clients    map[*Client]bool
	broadcast  chan []byte
	register   chan *Client
	unregister chan *Client

	input   chan []byte
	history []byte
}

func New() *Hub {
	return &Hub{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan []byte, 256),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		input:      make(chan []byte, 256),
		history:    make([]byte, 0, historySize),
	}
}

func (h *Hub) Run() {
	for {
		select {
		case client := <-h.register:
			if len(h.history) > 0 {
				historyCopy := make([]byte, len(h.history))
				copy(historyCopy, h.history)
				client.Send <- historyCopy
			}
			h.clients[client] = true

		case client := <-h.unregister:
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.Send)
			}

		case message := <-h.broadcast:
			h.appendToHistory(message)
			for client := range h.clients {
				select {
				case client.Send <- message:
				default:
					close(client.Send)
					delete(h.clients, client)
				}
			}
		}
	}
}

func (h *Hub) appendToHistory(data []byte) {
	h.history = append(h.history, data...)
	if len(h.history) > historySize {
		h.history = h.history[len(h.history)-historySize:]
	}
}

func (h *Hub) Register(client *Client) {
	h.register <- client
}

func (h *Hub) Unregister(client *Client) {
	h.unregister <- client
}

func (h *Hub) Broadcast(message []byte) {
	h.broadcast <- message
}

func (h *Hub) Input() chan []byte {
	return h.input
}

func (h *Hub) ClientCount() int {
	return len(h.clients)
}
