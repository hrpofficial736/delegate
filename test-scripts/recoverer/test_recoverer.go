package main

import (
	"context"

	"github.com/hrpofficial736/delegate/lib"
)

func main() {
	rcvr := lib.NewRecoverer()
	ctx := context.Background()
	rcvr.StartRecoverer(ctx)
}
