package a2amcp_test

import (
	"context"
	"log"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2aclient/agentcard"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// One agent, served to one caller over stdio.
func Example() {
	ctx := context.Background()
	card, err := agentcard.DefaultResolver.Resolve(ctx, "https://reviewer.example")
	if err != nil {
		log.Fatal(err)
	}
	client, err := a2aclient.NewFromCard(ctx, card)
	if err != nil {
		log.Fatal(err)
	}
	agents := a2amcp.New(a2amcp.Options{})
	if err := agents.Add("reviewer", client, card); err != nil {
		log.Fatal(err)
	}
	server, err := agents.Server()
	if err != nil {
		log.Fatal(err)
	}
	if err := server.Run(ctx, &mcp.StdioTransport{}); err != nil {
		log.Fatal(err)
	}
}
