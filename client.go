package main

import (
	"bufio"
	"flag"
	"log"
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


	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)

	u := url.URL{Scheme: "ws", Host: *addr, Path: "/echo"}

	log.Printf("connecting to %s", u.String())


	c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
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

	reader := bufio.NewReader(os.Stdin)
	
	t := ""
	// E Nasoala Rau :(
	for  {
		select {
		case t, err = <-reader.ReadString(byte('\n')):
			if err != nil {return}
			err := c.WriteMessage(websocket.TextMessage, []byte(msg))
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

			
