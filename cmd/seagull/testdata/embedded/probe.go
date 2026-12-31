package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"example.org/project/contracts"
	api "example.org/project/internal/generated/clients/native"
	"example.org/project/seagull"

	rpcchannel "github.com/v-grabko1999/seagull-rpc/channel"
	channel "github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/client"
)

func main() {
	key, err := seagull.ServerPublicKey()
	if err != nil {
		log.Fatal(err)
	}
	link := channel.NewClient(channel.ClientConfig{URL: "ws://" + os.Args[1] + "/rpc", Upgrade: "ws", KeyID: "local", SignPub: key, KeyStore: rotation.FileStore{}})
	conn, err := client.New(link)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err = conn.Start(ctx, client.Config{}); err != nil {
		if errors.Is(err, rpcchannel.ErrServerKey) {
			log.Fatal("rejected server key")
		}
		log.Fatal(err)
	}
	var response contracts.NotesEchoResponse
	if err = api.New(conn).Notes().EchoContext(ctx, &contracts.NotesEchoRequest{Value: "ok"}, &response); err != nil {
		log.Fatal(err)
	}
	fmt.Print(response.Value)
}
