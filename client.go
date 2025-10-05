package main

import (
	"fmt"
	"flag"
	"log"
	"net/url"
	"os"
	"os/signal"
	"time"

	"github.com/gorilla/websocket"
	tea "github.com/charmbracelet/bubbletea"
)


var addr = flag.String("addr", "localhost:6428", "http service address")
var username = flag.String("user", "anon", "username to be used in chat")

func Connection() *websocket.Conn {
	u := url.URL{Scheme: "ws", Host: *addr, Path:"/chat"}
	
	c, _, err:= websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		log.Fatal("dialing: ", err)
	}

	return c
}

type Message struct {
	senderUsername string
	contents	   string
}

type Model struct {
	chats chan []Message
	messageToSend chan string
	err   error
	signalChannel chan bool
}

func (m Model) Init() tea.Cmd{
	log.Println("initialized tea model")
	return nil
}

func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	log.Println("updating Model")
	

	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch msg.String() {
		case "q", "ctrl+c", "esc":
			return m, tea.Quit
		case "enter":
			m.messageToSend <- "Spoof message sent with enter"
			return m, nil
		default:
			return m, nil
		}
	default:
		return m, nil
	}
}


func (m Model) View() string {
	log.Println("Trying to render")
	s := fmt.Sprintln("Messages: ")

	for _, message := range(<-m.chats){
		s += fmt.Sprintln("    user: ", message.senderUsername)
		s += fmt.Sprintln("    ", message.contents)
	}

	log.Print(s)
	return s + "\n"

}


func handleMessageLog(addMessage chan Message, messageLog chan []Message) {
	concreteMessageLog := []Message{}

	for {
		log.Println("waiting in handle message log")
		select{
		case newMessage := <- addMessage:
			log.Println("appending message to log")
			concreteMessageLog = append(concreteMessageLog, newMessage)
		case messageLog <- concreteMessageLog:
			log.Println("sending messageLog")
		}
	}
}


func main(){
	flag.Parse()
	log.SetFlags(0)
	
	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)
	
	done := make(chan struct{})
	addMessage := make(chan Message)
	messageLog := make(chan []Message)
	sendMessageToServer := make(chan string)


	log.Println("exited program run")
	
	
	connection := Connection()
	defer connection.Close()

	connection.WriteMessage(websocket.TextMessage, []byte(*username))
	connection.WriteMessage(websocket.TextMessage, []byte("Spoof message"))	



	go func() {
		defer close(done)
		for {
			log.Println("waiting in anon function that reads messages")
			_, messageUser, err := connection.ReadMessage()
			if err != nil {
				log.Println("reading error: ", err)
				return
			}

			_, messageContents, err := connection.ReadMessage()
			if err != nil {
				log.Println("reading error: ", err)
			}
			log.Println("trying to add message")
			addMessage <- Message{string(messageUser), string(messageContents)}
		}
	}()

	
	go func() { // handle server I/O
		for {
			log.Println("waiting in server i/o")
			select{
			case <- done:
				return
			 //add write message case
			 case toSend := <- sendMessageToServer: 
				 log.Println("sending message")
				 err := connection.WriteMessage(websocket.TextMessage, []byte(toSend))
				 if err != nil {
					 log.Println("err writing message: ", err)
				 }
			case <- interrupt:
				log.Println("interrupt")
				err := connection.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
				if err != nil {
					log.Println("write close err:", err)
					return
				}
				
				select {
				case <-done:
				case <-time.After(time.Second):
				}
				os.Exit(0)
			}
		}
	}()


	log.Println("got to end of main")	
	
	//bubbleSignal := make(chan bool)

	bubbleProgram := tea.NewProgram(Model{chats: messageLog, messageToSend: sendMessageToServer, err: nil})

	go handleMessageLog(addMessage, messageLog)
	 //TODO: foloseste sync si waitgroup
	if _, err := bubbleProgram.Run(); err != nil {
		log.Fatal(err)
	}


}


