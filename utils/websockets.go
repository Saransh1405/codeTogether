package websockets

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

// create the upgrader to upgrade the http connection to a websocket connection
var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

// model for the hub which will manage the clients and the messages
type Hub struct {
	Rooms      map[string]*Room
	Clients    map[*Client]bool
	Register   chan *Client
	Unregister chan *Client
	Mutex      sync.RWMutex
	redis      *redis.Client
}

// model for the client
type Client struct {
	ID       string
	Room     *Room
	Conn     *websocket.Conn
	Send     chan []byte
	Hub      *Hub
	UserID   string `json:"user_id"`
	Username string `json:"username"`
	JoinedAt time.Time
	LastSeen time.Time
}

// model for the message sent by the client or server
type Message struct {
	Type      string
	Sender    *Client
	Content   string
	Data      DrawData
	RoomId    string
	Timestamp int64
}

// For drawing operations
type DrawData struct {
	X         float64 `json:"x,omitempty"`
	Y         float64 `json:"y,omitempty"`
	LastX     float64 `json:"lastX,omitempty"`
	LastY     float64 `json:"lastY,omitempty"`
	Color     string  `json:"color,omitempty"`
	LineWidth float64 `json:"lineWidth,omitempty"`
	Tool      string  `json:"tool,omitempty"` // "pen", "eraser", "rectangle", "circle"

	// For shapes
	Width  float64 `json:"width,omitempty"`
	Height float64 `json:"height,omitempty"`

	// For cursor tracking
	CursorX float64 `json:"cursorX,omitempty"`
	CursorY float64 `json:"cursorY,omitempty"`
}

// RoomResponse represents the response structure for room information
type RoomResponse struct {
	ID          string             `json:"id"`
	Name        string             `json:"name"`
	ActiveUsers int                `json:"active_users"`
	CreatedAt   int64              `json:"created_at"`
	Status      string             `json:"status"`
	Users       []RoomUserResponse `json:"users,omitempty"`
	CanvasData  []DrawData         `json:"canvas_data,omitempty"`
}

// RoomUserResponse represents user information in a room
type RoomUserResponse struct {
	ID       string `json:"id"`
	Username string `json:"username"`
	JoinedAt int64  `json:"joined_at"`
	LastSeen int64  `json:"last_seen"`
	IsOnline bool   `json:"is_online"`
}

// model for the room created by the clients
type Room struct {
	ID        string
	Clients   map[*Client]bool
	Mutex     sync.RWMutex
	RedisKey  string
	Broadcast chan []byte
	Send      chan []byte
}

// RoomListResponse represents the response structure for listing rooms
type RoomListResponse struct {
	Rooms    []RoomResponse `json:"rooms"`
	Total    int            `json:"total"`
	Page     int            `json:"page"`
	PageSize int            `json:"page_size"`
	HasMore  bool           `json:"has_more"`
}

// Message Types
const (
	// Connection management
	MessageTypeJoinRoom   = "join_room"
	MessageTypeLeaveRoom  = "leave_room"
	MessageTypeUserJoined = "user_joined"
	MessageTypeUserLeft   = "user_left"

	// Document collaboration
	MessageTypeDrawingStart     = "draw_start"
	MessageTypeDrawingContinues = "draw_move"
	MessageTypeDrawingStop      = "draw_end"

	// shapes
	MessageTypeShape      = "shape"
	MessageTypeErase      = "erase"
	MessageTypeClear      = "clear"
	MessageTypeCursorMove = "cursor_move"

	// Chat
	MessageTypeChatMessage = "chat_message"

	// System
	MessageTypeError = "error"
	MessageTypeAck   = "ack"
)

// creates a new hub
func NewHub() *Hub {
	return &Hub{
		Rooms:      make(map[string]*Room),
		Clients:    make(map[*Client]bool),
		Register:   make(chan *Client),
		Unregister: make(chan *Client),
	}
}

// create the hub
func (h *Hub) Run() {
	for {
		select {
		case client := <-h.Register:
			// registers the client to the hub
			h.Clients[client] = true
			if client.Room != nil {
				// handle if the room does not exist
				if _, ok := h.Rooms[client.Room.ID]; !ok {
					// room does not exist create the room
					h.Rooms[client.Room.ID] = client.Room

					// initialize the rooms clients name
					if client.Room.Clients == nil {
						client.Room.Clients = make(map[*Client]bool)
					}

					log.Printf("Created new room: %s", client.Room.ID)
				}

				// add the client to the room
				client.Room.Clients[client] = true
			}
			log.Println("Client registered", client)

		case client := <-h.Unregister:
			// unregisters the client from the hub
			if _, ok := h.Clients[client]; ok {
				// delete the client from room
				if client.Room != nil {
					if room, exists := h.Rooms[client.Room.ID]; exists {
						delete(room.Clients, client)

						// check if room has any members if not then delete
						if len(room.Clients) == 0 {
							delete(h.Rooms, client.Room.ID)
							log.Printf("Deleted empty room: %s", client.Room.ID)
						}
					}
				}

				// delete the client from hub
				delete(h.Clients, client)
				close(client.Send)
				log.Printf("Client %s disconnected. Total clients: %d", client.ID, len(h.Clients))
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
		_, raw, err := c.Conn.ReadMessage()
		if err != nil {
			log.Println("Error reading message:", err)
			break
		}

		// Parse incoming message
		var incomingMsg struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}

		if err := json.Unmarshal(raw, &incomingMsg); err != nil {
			log.Println("Error unmarshaling:", err)
			continue
		}

		// Create response message
		msg := Message{
			Type:      incomingMsg.Type,
			Sender:    c,
			RoomId:    c.Room.ID,
			Timestamp: time.Now().UnixMilli(),
		}

		switch msg.Type {
		case "draw_start", "draw_move", "draw_end", "shape", "erase":
			var drawData DrawData
			err := json.Unmarshal(incomingMsg.Data, &drawData)
			if err != nil {
				log.Println("Error unmarshaling:", err)
				return
			}
			msg.Data = drawData

		case "cursor_move":
			var drawData DrawData
			err := json.Unmarshal(incomingMsg.Data, &drawData)
			if err != nil {
				log.Println("Error unmarshaling:", err)
				return
			}
			msg.Data = drawData

		case "clear":
		}

		// Create a clean message for broadcasting without circular references
		broadcastMsg := map[string]interface{}{
			"type": msg.Type,
			"data": msg.Data,
		}

		b, err := json.Marshal(broadcastMsg)
		if err != nil {
			log.Println("marshal error:", err)
			continue
		}

		c.Room.Broadcast <- b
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

// create the room
func (r *Room) Run() {
	for {
		select {
		case message := <-r.Broadcast:
			// broadcasts the message to all the clients in the room
			for client := range r.Clients {
				select {
				case client.Send <- message:
					log.Println("Sending message to all clients in room")

				default:
					close(client.Send)
					delete(r.Clients, client)
				}
			}

		}
	}
}

// FindOrCreateRoom returns an existing room or creates a new one.
func (h *Hub) FindOrCreateRoom(id string) *Room {
	h.Mutex.Lock()
	defer h.Mutex.Unlock()

	if room, ok := h.Rooms[id]; ok {
		return room
	}
	room := &Room{
		ID:        id,
		Clients:   make(map[*Client]bool),
		Broadcast: make(chan []byte),
	}
	h.Rooms[id] = room

	// Start the room’s run() loop
	go room.Run()

	return room
}
