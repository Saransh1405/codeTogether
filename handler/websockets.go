package handler

import (
	"fmt"
	"time"
	websockets "websockets/utils"

	"github.com/gin-gonic/gin"
)

func HandleWebsocket(hub *websockets.Hub, c *gin.Context) {
	// upgrade the connection to a websocket, it handles the handshake between client and server to convert to websocket from http
	ws, err := websockets.Upgrade(c, c.Writer, c.Request, nil)
	if err != nil {
		fmt.Println("Error upgrading to websocket:", err)
		return
	}

	// create a new client
	clientID := fmt.Sprintf("user_%d", time.Now().Unix()) // use the current timestamp as the client ID
	client := websockets.Client{
		ID:   clientID,
		Conn: ws,
		Send: make(chan []byte, 256),
		Hub:  hub,
	}

	// register the client to the hub
	client.Hub.Register <- &client

	// start the client's read and write goroutines
	go client.Read()
	go client.Write()
}
