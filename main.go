package main

import (
	"fmt"
	"net/http"
	"time"
	"websockets/handler"
	websockets "websockets/utils"

	"github.com/gin-gonic/gin"
)

func main() {
	router := gin.Default()

	// create a new hub
	hub := websockets.NewHub()
	go hub.Run()

	// start the server
	router.GET("/ws", func(c *gin.Context) {
		handler.HandleWebsocket(hub, c)
	})

	// API endpoint to send messages programmatically
	// this endpoint sends the message to all the clients connected to the hub like a broadcast message
	router.POST("/api/broadcast", func(c *gin.Context) {
		var req struct {
			Message string `json:"message" binding:"required"`
		}

		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		broadcastMsg := fmt.Sprintf(`{"type":"broadcast","content":"%s","from":"server","time":"%s"}`,
			req.Message, time.Now().Format("15:04:05"))

		hub.Broadcast <- []byte(broadcastMsg)
		c.JSON(http.StatusOK, gin.H{"status": "message sent"})
	})

	router.Run(":8080")
}
