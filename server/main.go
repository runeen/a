package server

import (
	"errors"
	"flag"
	"log"
	//"fmt"
	"net/http"
	"strconv"

	"github.com/gorilla/websocket"
)

var addr = flag.String("addr", "localhost:6428", "http service address")

type User struct {
	username   string
	connection *websocket.Conn
}

//TODO: TRANFORMA IN TIP MAI GENERIC (COMMAND/REQUEST)
type Message struct {
	username string
	message  []byte
}

func removeUserFromSlice(users []User, toRemove string) ([]User, error) {
	indexToRemove := 0

	for toRemove != users[indexToRemove].username {
		indexToRemove++
		if indexToRemove == len(users) {
			return nil, errors.New("Could not find connection to remove")
		}
	}

	users = append(users[:indexToRemove], users[indexToRemove+1:]...)
	return users, nil

}

func handleActiveUsers(userToAdd chan User, userToRemove chan User, users chan []User) {
	activeUsers := []User{}
	var err error
	for {
		log.Println(activeUsers)
		select {
		case toAdd := <-userToAdd:
			ok := true
			for _, existingUser := range activeUsers {
				if toAdd.username == existingUser.username {
					toAdd.connection.Close()
					ok = false
					break
				}
			}
			if ok {
				activeUsers = append(activeUsers, toAdd)
			}

		case toRemove := <-userToRemove:
			activeUsers, err = removeUserFromSlice(activeUsers, toRemove.username)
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

	newMessage <- Message{"SERVER", []byte(user.username + " Connected")}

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

	newMessage <- Message{"SERVER", []byte(user.username + " DISCONNECTED")}

}


func (message Message) ByteArr() []byte {
	messageString := "\x01\x02"
	messageString += message.username
	messageString += "\x03"
	messageString += string(message.message)

	return []byte(messageString)
}

func respondToUsers(newMessage chan Message, users chan []User) error {
	for {
		select {
		case messageToSend := <-newMessage:
			activeUsers := <-users

			bytesToSend := messageToSend.ByteArr()

			for _, user := range activeUsers {
				err := user.connection.WriteMessage(1, bytesToSend)
				if err != nil {
					log.Println("Error sendingToAllUsers: ", err)
				}
			}
		}
	}
}

func UsernameExists(users chan []User, username string) bool {
	log.Println("intru in usernameExists")
	concreteUsers := <-users

	for _, user := range concreteUsers {
		log.Println("comparing: " + user.username + " " + username)
		if username == user.username {
			return true
		}
	}

	return false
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

		_, usernameBytes, err := connection.ReadMessage()
		if err != nil {
			log.Println(err)
		}

		username := string(usernameBytes)

		isUsernameValid := !UsernameExists(users, username)
		suffix := 0
		var usernameToCheck string

		for !isUsernameValid {
			suffix++
			usernameToCheck = username + strconv.Itoa(suffix)
			log.Println(string(suffix))
			isUsernameValid = !UsernameExists(users, usernameToCheck)
		}

		if suffix != 0 {
			username += strconv.Itoa(suffix)
			err = connection.WriteMessage(websocket.TextMessage, []byte("\x05"+username))
			if err != nil {
				log.Println(err)
			}
		} else {
			err = connection.WriteMessage(websocket.TextMessage, []byte("\x04"))
			if err != nil {
				log.Println("error sending ok")
			}

		}

		user := User{username, connection}

		userToAdd <- user

		go listenToUser(user, newMessage, userToRemove)
	}

	go handleActiveUsers(userToAdd, userToRemove, users)
	go respondToUsers(newMessage, users)

	http.HandleFunc("/chat", handleChat)
	http.ListenAndServe(*addr, nil)
}
