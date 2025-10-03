package main


import (
	"flag"
	"log"
	"net/http"
	"errors"
	"bytes"
	
	"github.com/gorilla/websocket"
)

var addr = flag.String("addr", "localhost:6428", "http service address")

func addClients(connectionToAdd chan *websocket.Conn, connections chan connectionArrayValue) {
	connectedUsers := []*websocket.Conn{}

	for {
		select {
		case newConnection := <-connectionToAdd:
			connectedUsers = append(connectedUsers, newConnection)
			connections <- connectionArrayValue{connections: connectedUsers, sender: "addClients"}
		case newArrayValue := <-connections:
			if newArrayValue.sender != "addClients" {
				connectedUsers = newArrayValue.connections
			}
		}
	}

}


func removeConnectionFromArray(connections []*websocket.Conn, toRemove *websocket.Conn) error {
	indexToRemove := 0

	for connections[indexToRemove] != connections[indexToRemove] {
		indexToRemove++
		if indexToRemove == len(connections) {
			return errors.New("Could not find connection to remove")
		}
	}
	
	connections = append(connections[: indexToRemove], connections[indexToRemove + 1:]...)
	return nil
}


func removeClients(connectionToRemove chan *websocket.Conn, connections chan connectionArrayValue) {
	connectedUsers := []*websocket.Conn{}

	for {
		select {
		case toRemove := <-connectionToRemove:
			err := removeConnectionFromArray(connectedUsers, toRemove)
			if err != nil {
				log.Println("removeClients: %v", err)
				panic(err)
			}
			connections <-connectionArrayValue{connections: connectedUsers, sender: "removeClients"}
		case newArrayValue := <-connections:
			if newArrayValue.sender != "removeClients" {
				connectedUsers = newArrayValue.connections
			}
		}
	}
	
}

func listenToClient(connection *websocket.Conn, newMessage chan []byte, connectionToRemove chan *websocket.Conn) { 
	defer func() {
		connectionToRemove <- connection
		connection.Close()
	}()

	for {
		_, message, err := connection.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("error: %v", err)
			}
			break
		}

		newMessage <- bytes.TrimSpace(message)
	}

}

func respondToClients(newMessage chan []byte, connections chan connectionArrayValue) error {
	activeConnections := []*websocket.Conn{}
	
	for{
		select{
		case newArrayValue := <- connections:
			activeConnections = newArrayValue.connections 
			log.Printf("%d", len(activeConnections))
		case messageToSend := <- newMessage:
			for _, connection := range(activeConnections) {
				err := connection.WriteMessage(1, []byte(messageToSend))
					log.Println("sendingToAllUsers: %v", err)
				}
		}
	}
}


var upgrader = websocket.Upgrader{}

type connectionArrayValue struct {
	connections []*websocket.Conn
	sender string
}



func main() {

	connectionToAdd := make(chan *websocket.Conn)//PROBLEMATIC
	connectionToRemove := make(chan* websocket.Conn)//PROBLEMATIC
	connections := make(chan connectionArrayValue)//PROBLEMATIC 
	newMessage := make(chan []byte)

	handleChat := func(w http.ResponseWriter, r *http.Request) {
		connection, err := upgrader.Upgrade(w, r, nil)

		if err != nil { 
			log.Println("upgrading: ", err) 
			return
		}

		connectionToAdd<-connection

		go listenToClient(connection, newMessage, connectionToRemove)
	}
	
	go addClients(connectionToAdd, connections)
	go removeClients(connectionToRemove, connections)
	go respondToClients(newMessage, connections)	


	http.HandleFunc("/chat", handleChat)
	
	http.ListenAndServe(*addr, nil)
}




