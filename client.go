package main

import (
	"bufio"
	"flag"
	"log"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"time"

	"github.com/gorilla/websocket"
)

var addr = flag.String("addr", "localhost:6428", "http service address")

func main() {
	flag.Parse()

	log.SetFlags(0)

	reader := bufio.NewReader(os.Stdin)
	log.Printf("select username: ")
	username, err := reader.ReadString('\n') 

	username = username[:len(username) - 1]
	if err != nil { return }


	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)

	u := url.URL{Scheme: "ws", Host: *addr, Path: "/chat"}

	log.Printf("connecting to %s", u.String())


	c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil  {
		log.Fatal("dial:", err)
	}
	defer c.Close()

	done := make(chan struct{})

	

	go func() {
		defer close(done)
		for {
			_, message, err := c.ReadMessage()
			if err != nil {
				log.Println("read:", err)
				return
			}
			log.Printf("recv: %s", message)
		}
	}()
	
	input := make(chan string)

	go func() {
		for {
			text, err := reader.ReadString('\n');
			if err != nil { return }
			text = fmt.Sprintf("user: %s\n - %s\n", username, text)
			input <- text
		}
	}()
	
	for  {
		select {
		case t := <-input:

			err := c.WriteMessage(websocket.TextMessage, []byte(t))
			if err != nil {return}

		case <-interrupt:
			log.Println("interrupt")

			err := c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))

			if err != nil { return }

			select {
			case <-done:
		    case <-time.After(time.Second):
			}
			return
		}
	}
}

			
