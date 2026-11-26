package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"pagetable/internal/demo"
	"pagetable/internal/server"
	"pagetable/web"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	fill := flag.Int("fill", 70, "page fill percent")
	houses := flag.Int("houses", 40, "guesthouses")
	rooms := flag.Int("rooms", 12, "rooms per guesthouse")
	pageSize := flag.Int("page-size", 8192, "page size bytes")
	seed := flag.Uint64("seed", 20261127, "seed")
	flag.Parse()

	o := demo.DefaultOptions()
	o.FillPercent = *fill
	o.Houses = *houses
	o.RoomsPerGH = *rooms
	o.PageSize = *pageSize
	o.Seed = *seed

	d := demo.New(o)
	d.Start()
	defer d.Stop()

	h := server.New(d).Handler(web.FS)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		srv.Close()
	}()
	fmt.Printf("page explorer on http://%s\n", *addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
