package main

import (
	"log"
	"time"
	"websockets/handler"
	websockets "websockets/utils"

	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
)

func main() {
	// Enable debug logging
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	router := gin.Default()

	config := cors.DefaultConfig()
	config.AllowOrigins = []string{"*"} // In production, specify your actual domains
	config.AllowMethods = []string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
	config.AllowHeaders = []string{"Origin", "Content-Length", "Content-Type", "Authorization", "X-Requested-With"}
	config.AllowCredentials = true

	router.Use(cors.New(config))

	// Add custom debug middleware
	router.Use(func(c *gin.Context) {
		c.Next()
	})

	// create a new hub
	hub := websockets.NewHub()
	go hub.Run()

	// WebSocket endpoint with room ID parameter
	router.GET("/ws/:roomId", func(c *gin.Context) {
		roomId := c.Param("roomId")
		handler.HandleWebsocket(hub, c, roomId)
	})

	// Room page - displays the whiteboard
	router.GET("/room/:roomId", func(c *gin.Context) {
		roomId := c.Param("roomId")
		c.HTML(200, "room.html", gin.H{
			"RoomId": roomId,
		})
	})

	api := router.Group("/api/v1")
	{
		// Room management endpoints
		rooms := api.Group("/rooms")
		{
			rooms.GET("", handler.GetRoomsList(hub))        // GET /api/v1/rooms - List all rooms
			rooms.GET("/:roomId", handler.GetRoomInfo(hub)) // GET /api/v1/rooms/:roomId - Get room info
			rooms.GET("/:roomId/stats", getRoomStats(hub))  // GET /api/v1/rooms/:roomId/stats - Get room stats
		}
	}

	// Add a health check endpoint
	router.GET("/health", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "ok"})
	})

	log.Println("Server starting on :9000")
	router.Run(":9000")
}

// getRoomStats retrieves statistics about a room
func getRoomStats(hub *websockets.Hub) gin.HandlerFunc {
	return func(c *gin.Context) {
		roomID := c.Param("roomId")
		log.Printf("GET /api/v1/rooms/%s/stats - Getting room stats", roomID)

		if roomID == "" {
			c.JSON(400, gin.H{
				"error": gin.H{
					"code":    "INVALID_ROOM_ID",
					"message": "Room ID is required",
				},
			})
			return
		}

		hub.Mutex.RLock()
		room, exists := hub.Rooms[roomID]
		hub.Mutex.RUnlock()

		if !exists {
			log.Printf("Room %s not found for stats", roomID)
			c.JSON(404, gin.H{
				"error": gin.H{
					"code":    "ROOM_NOT_FOUND",
					"message": "Room not found",
				},
			})
			return
		}

		room.Mutex.RLock()
		activeUsers := len(room.Clients)
		room.Mutex.RUnlock()

		stats := gin.H{
			"room_id":       roomID,
			"active_users":  activeUsers,
			"total_users":   activeUsers, // Can be enhanced to track historical data
			"created_at":    time.Now().Unix(),
			"last_activity": time.Now().Unix(),
		}

		log.Printf("Room %s stats: %d active users", roomID, activeUsers)
		c.JSON(200, stats)
	}
}
