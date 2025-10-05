package main

import (
	//"bytes"
	"errors"
	"flag"
	"log"
	"fmt"
	"net/http"

	"github.com/gorilla/websocket"
)

var addr = flag.String("addr", "localhost:6428", "http service address")

type User struct {
	username	string
	connection  *websocket.Conn
}

type Message struct {
	username	string
	message		[]byte	
}

func removeUserFromSlice(users []User, toRemove string) error {
	indexToRemove := 0

	for toRemove != users[indexToRemove].username {
		indexToRemove++
		if indexToRemove == len(users) {
			return errors.New("Could not find connection to remove")
		}
	}

	users = append(users[:indexToRemove], users[indexToRemove+1:]...)
	return nil
}

func handleActiveUsers(userToAdd chan User, userToRemove chan User, users chan []User) {
	activeUsers := []User{}

	for {
		select {
		case toAdd := <-userToAdd:
			activeUsers = append(activeUsers, toAdd)
		case toRemove := <-userToRemove:
			err := removeUserFromSlice(activeUsers, toRemove.username)
			if err != nil {
				log.Printf("%v", err)
			}
		case users <- activeUsers:
		}
	}
}

func listenToUser(user User, newMessage chan Message, userToRemove chan User) {
	defer func() {
		userToRemove <- user 
		user.connection.Close()
	}()

	for {
		_, message, err := user.connection.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("error: %v", err)
			}
			break
		}
		newMessage <- Message{user.username, message}
	}

}

func messageByteArr(message Message) []byte {
	
	messageString := fmt.Sprintf("%s\n%s", message.username, string(message.message))
	fmt.Println(messageString)
	return []byte(messageString)
}

func respondToUsers(newMessage chan Message, users chan []User) error {
	for {
		select {
		case messageToSend := <-newMessage:
			activeUsers := <-users
			bytesToSend := messageByteArr(messageToSend)
			for _, user := range activeUsers{
				if user.username != messageToSend.username {	
					err := user.connection.WriteMessage(1, bytesToSend) 
					if err != nil {
						log.Println("sendingToAllUsers: %v", err)
					}
				}
			}
		}
	}
}


var upgrader = websocket.Upgrader{}

func main() {
	userToAdd := make(chan User)
	userToRemove := make(chan User)
	users := make(chan []User)
	newMessage := make(chan Message)

	handleChat := func(w http.ResponseWriter, r *http.Request) {
		connection, err := upgrader.Upgrade(w, r, nil)

		if err != nil {
			log.Println("upgrading: ", err)
			return
		}
		
		_, username, err := connection.ReadMessage()
		if err != nil {
			log.Println(err)
		}

		user := User{string(username), connection}

		userToAdd <- user 

		go listenToUser(user, newMessage, userToRemove)
	}

	go handleActiveUsers(userToAdd, userToRemove, users)
	go respondToUsers(newMessage, users)

	http.HandleFunc("/chat", handleChat)
	http.ListenAndServe(*addr, nil)
}
