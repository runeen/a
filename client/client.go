package client 

import (
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"time"

	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/gorilla/websocket"
)

var addr = flag.String("addr", "localhost:6428", "http service address")
var username = flag.String("user", "anon", "username to be used in chat")
var debug = flag.Bool("debug", false, "Print debug data")

type (
	errMsg error
)

type Message struct {
	senderUsername string
	contents       string
}

type Model struct {
	server    Server
	textInput textinput.Model
	err       error
}

type Server struct {
	connection *websocket.Conn
	messageLog chan []Message
	addMessage chan Message
}

func NewServer(url url.URL) Server {
	if *debug {
		log.Println("intru in newServer")
	}
	connection, _, err := websocket.DefaultDialer.Dial(url.String(), nil)
	if err != nil {
		log.Println("error diaing: ", err)
	}

	messageLog := make(chan []Message)
	addMessage := make(chan Message)

	bytesToSend := []byte{'\x00'}
	bytesToSend = append(bytesToSend, []byte(*username)...)

	err = connection.WriteMessage(websocket.TextMessage, bytesToSend)
	if err != nil {
		log.Print("error sending username: ", err)
	}

	_, usernameResponse, err := connection.ReadMessage()
	if err != nil {
		log.Print("error confirming username: ", err)
	}

	if *debug {
		log.Println("username response ", string(usernameResponse))
	}

	if usernameResponse[0] == '\x04' {
	}

	if usernameResponse[0] == '\x05' {
		*username = string(usernameResponse[1:])
	}

	if *debug {
		log.Println(*username)
	}

	if *debug {
		log.Println("created Server")
	}
	newServer := Server{connection, messageLog, addMessage}
	go newServer.Listen()
	go newServer.HandleLogs()

	if *debug {
		log.Println("Returning new server")
	}
	return newServer
}

func (server Server) HandleLogs() {
	concreteMessageLog := []Message{}
	for {
		select {
		case newMessage := <-server.addMessage:
			concreteMessageLog = append(concreteMessageLog, newMessage)
		case server.messageLog <- concreteMessageLog:
		}
	}
}

func (server Server) Listen() {
	for {
		_, recievedBytes, err := server.connection.ReadMessage()
		if err != nil {
			log.Println("err reading: ", err)
			return
		}

		switch recievedBytes[0] {
		case '\x01': // New Message
			senderUsername := ""
			contents := ""

			addingTo := 0 // 1 - username, 2 - message

			for idx, char := range recievedBytes {
				if idx == 0 {
					continue
				}

				switch addingTo {
				case 0:
					if char == '\x02' {
						addingTo = 1
						continue
					}
				case 1:
					if char == '\x03' {
						addingTo = 2
						continue
					}
					senderUsername += string(char)
				case 2:
					contents += string(char)
				}
			}

			newMessage := Message{senderUsername, contents}
			server.addMessage <- newMessage
		}
	}
}

func (server Server) SendMessage(message string) {
	err := server.connection.WriteMessage(websocket.TextMessage, []byte(message))
	if err != nil {
		log.Println("sending to server error: ", err)
	}
}

func (m Model) Init() tea.Cmd {
	if *debug {
		log.Println("initialized tea model")
	}

	return textinput.Blink
}

func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	if *debug {
		log.Println("updating Model")
	}
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch msg.Type {
		case tea.KeyCtrlC, tea.KeyEsc:
			if *debug {
				log.Println("interrupt")
			}

			err := m.server.connection.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			if err != nil {
				log.Println("write close err:", err)
			}
			select {
			case <-time.After(time.Second):
			}
			m.server.connection.Close()
			return m, tea.Quit

		case tea.KeyEnter:
			if m.textInput.Value() != "" {
				m.server.SendMessage(m.textInput.Value())
				m.textInput.SetValue("")
				return m, nil
			}
		}

	case errMsg:
		m.err = msg
		return m, nil
	}

	m.textInput, cmd = m.textInput.Update(msg)
	return m, cmd
}

func (m Model) View() string {
	if *debug {
		log.Println("Trying to render")
	}

	s := fmt.Sprintln("USER: %s", *username)
	s += fmt.Sprintln("Server: %s", *addr)
	s += "-----------------------------"
	s += fmt.Sprintln("Messages: ")

	for _, message := range <-m.server.messageLog {
		s += message.senderUsername
		s += ": "
		s += message.contents
		s += "\n"
	}

	s += *username
	s += ": "
	s += m.textInput.View()

	return s + "\n"

}

func main() {
	flag.Parse()
	log.SetFlags(0)

	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)

	ti := textinput.New()
	ti.Focus()

	bubbleProgram := tea.NewProgram(Model{server: NewServer(url.URL{Scheme: "ws", Host: *addr, Path: "/chat"}), textInput: ti})
	//TODO: foloseste sync si waitgroup

	if _, err := bubbleProgram.Run(); err != nil {
		log.Fatal(err)
	}

}
