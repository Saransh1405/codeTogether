package websockets

import (
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// create the upgrader to upgrade the http connection to a websocket connection
var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func Upgrade(c *gin.Context, w http.ResponseWriter, r *http.Request, responseHeader http.Header) (*websocket.Conn, error) {
	return upgrader.Upgrade(w, r, responseHeader)
}

// model for the hub which will manage the clients and the messages
type Hub struct {
	Clients    map[*Client]bool
	Broadcast  chan []byte
	Register   chan *Client
	Unregister chan *Client
}

// model for the client
type Client struct {
	ID   string
	Conn *websocket.Conn
	Send chan []byte
	Hub  *Hub
}

// model for the message sent by the client or server
type Message struct {
	Type      string
	Sender    *Client
	Recipient *Client
	Content   []byte
	Timestamp int64
}

// model for the room created by the clients
type Room struct {
	ID      string
	Clients map[*Client]bool
}

// creates a new hub
func NewHub() *Hub {
	return &Hub{
		Clients:    make(map[*Client]bool),
		Broadcast:  make(chan []byte),
		Register:   make(chan *Client),
		Unregister: make(chan *Client),
	}
}

// create the hub
func (h *Hub) Run() {
	for {
		select {
		case client := <-h.Register: // registers the client to the hub
			h.Clients[client] = true
			log.Println("Client registered", client)
		case client := <-h.Unregister: // unregisters the client from the hub
			if _, ok := h.Clients[client]; ok {
				delete(h.Clients, client)
				close(client.Send)
				log.Printf("Client %s disconnected. Total clients: %d", client.ID, len(h.Clients))
			}
		case message := <-h.Broadcast: // broadcasts the message to all clients
			log.Printf("Sending message to all clients: %s", message)
			for client := range h.Clients {
				select {
				case client.Send <- message:
				default:
					close(client.Send)
					delete(h.Clients, client)
				}
			}
		}
	}
}

// read the message from the client from the websocket connection
func (c *Client) Read() {
	// defer the unregister and close the connection
	defer func() {
		c.Hub.Unregister <- c
		c.Conn.Close()
	}()

	// set the read deadline and pong handler
	c.Conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.Conn.SetPongHandler(func(string) error {
		c.Conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	// read the message from the client
	for {
		_, message, err := c.Conn.ReadMessage()
		if err != nil {
			log.Println("Error reading message:", err)
			break
		}

		broadcastMsg := fmt.Sprintf(
			`{"type":"message","content":"%s","from":"%s","time":"%s"}`,
			string(message), c.ID, time.Now().Format("15:04:05"),
		)
		c.Hub.Broadcast <- []byte(broadcastMsg)
	}
}

// write the message to the client from the websocket connection
func (c *Client) Write() {
	ticker := time.NewTicker(5 * time.Second)
	defer func() {
		ticker.Stop()
		c.Conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.Send:
			if !ok {
				c.Conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			// set the write deadline
			c.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))

			// get the next writer
			w, err := c.Conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}

			// write the message to the client
			w.Write(message)

			// add queued messages to the current websocket message
			n := len(c.Send)
			for i := 0; i < n; i++ {
				w.Write(<-c.Send)
			}

			// close the writer
			if err := w.Close(); err != nil {
				return
			}

		case <-ticker.C:
			c.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.Conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
