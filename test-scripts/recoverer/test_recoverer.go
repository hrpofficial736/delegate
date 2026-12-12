package main

import (
	"context"
	"fmt"

	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/observability"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	rgstry := prometheus.NewRegistry()
	obs, obsErr := observability.NewObserver(rgstry)

	if obsErr != nil {
		fmt.Println(obsErr)
		return
	}
	rcvr := lib.NewRecoverer(obs)
	ctx := context.Background()
	if err := rcvr.StartRecoverer(ctx); err != nil {
		return
	}
}
