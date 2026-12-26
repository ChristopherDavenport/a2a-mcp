package a2amcp_test

import (
	"context"
	"log"
	"os"

	a2amcp "github.com/ChristopherDavenport/a2a-mcp"
	"github.com/ChristopherDavenport/a2a-mcp/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// One agent, served to one caller over stdio.
func Example() {
	ctx := context.Background()
	client, card, err := connect.Dial(ctx, "https://reviewer.example", connect.Options{Token: os.Getenv("REVIEWER_TOKEN")})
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
