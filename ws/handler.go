package ws

import (
	"encoding/json"
	"log"
	"net/http"

	"cloudmux/hub"
	"cloudmux/session"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type ResizeMessage struct {
	Type string `json:"type"`
	Cols uint16 `json:"cols"`
	Rows uint16 `json:"rows"`
}

func Handler(w http.ResponseWriter, r *http.Request) {
	sess := session.GetDefault()
	if sess == nil {
		http.Error(w, "session not available", http.StatusInternalServerError)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("upgrade error: %v", err)
		return
	}

	client := &hub.Client{
		Conn: conn,
		Send: make(chan []byte, 256),
	}

	sess.Hub().Register(client)
	sess.AddClient()

	go writePump(client, sess.Hub())
	go readPump(client, sess.Hub(), sess)
}

func readPump(client *hub.Client, h *hub.Hub, sess *session.Session) {
	defer func() {
		h.Unregister(client)
		sess.RemoveClient()
		client.Conn.Close()
	}()

	client.Conn.SetReadLimit(512 * 1024)

	for {
		_, message, err := client.Conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("read error: %v", err)
			}
			break
		}

		var resize ResizeMessage
		if err := json.Unmarshal(message, &resize); err == nil && resize.Type == "resize" {
			sess.Resize(resize.Cols, resize.Rows)
			continue
		}

		h.Input() <- message
	}
}

func writePump(client *hub.Client, h *hub.Hub) {
	defer client.Conn.Close()

	for {
		message, ok := <-client.Send
		if !ok {
			client.Conn.WriteMessage(websocket.CloseMessage, []byte{})
			return
		}

		if err := client.Conn.WriteMessage(websocket.BinaryMessage, message); err != nil {
			return
		}
	}
}
