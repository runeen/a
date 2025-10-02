package main


import (
	"fmt"
	"flag"
	"log"
	"net/http"
	
	"github.com/gorilla/websocket"
)

var addr = flag.String("addr", "localhost:6428", "https service address")

var upgrader = websocket.Upgrader{}

func echo(w http.ResponseWriter, req *http.Request) {
	c, err := upgrader.Upgrade(w, req, nil)

	if err != nil {
		return
	}

	defer c.Close();

	for {
		mt, message, err := c.ReadMessage()
		if err != nil {
			break
		}
		log.Printf("recv: %s", message)
		

		err = c.WriteMessage(mt, message)
		if err != nil {
			break
		}
	}
}



func hello(w http.ResponseWriter, req *http.Request){
	fmt.Fprintf(w, "cristina este foarte draguta :3\n")
}


func main() {
	http.HandleFunc("/", hello)

	http.HandleFunc("/echo", echo)
	http.ListenAndServe(":6428", nil)
}


