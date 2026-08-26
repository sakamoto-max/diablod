package app

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/sakamoto-max/diablod/internals/config"
	"github.com/sakamoto-max/diablod/internals/daemon"
	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
	handler "github.com/sakamoto-max/diablod/internals/handlers"
	"github.com/sakamoto-max/diablod/internals/router"
	"github.com/sakamoto-max/diablod/internals/store"
	"github.com/sakamoto-max/diablod/internals/synchronizer"
	"github.com/sakamoto-max/diablod/internals/workers"
)

type app struct {
	HttpServer               *http.Server
	Daemon                   *daemon.Daemon
	workers                  []*workers.Worker
	synchronizer             *synchronizer.Synchronizer
	ChanforDaemonAndHandlers chan dto.Http
	DaemonCtx                context.Context
	DaemonWg                 *sync.WaitGroup
	workersWg                *sync.WaitGroup
	syncWg                   *sync.WaitGroup
	syncCancel               context.CancelFunc
	workerCancel             context.CancelFunc
	DaemonCtxCancel          context.CancelFunc
	daemonAndWorkersChan     chan domain.EventData
	workersAndSyncChan       chan domain.EventData
}


func NewApp(config *config.Config) *app {

	daemonAndHandlersChan := make(chan dto.Http, 1)
	daemonAndWorkersChan := make(chan domain.EventData, 100)
	workersAndSyncChan := make(chan domain.EventData, 100)

	// make http server
	handler := handler.New(daemonAndHandlersChan)
	router := router.New(handler)

	server := http.Server{
		Addr:    ":" + config.HTTP.Port,
		Handler: router,
	}

	// make workers
	workersCtx, workerCancel := context.WithCancel(context.Background())

	workers := workers.MakeWorkers(workersCtx, 5, daemonAndWorkersChan, workersAndSyncChan)

	watcherTicker := time.NewTicker(time.Minute * 10)
	syncTicker := time.NewTicker(time.Minute * 5)


	// make daemon
	daemonCtx, cancel := context.WithCancel(context.Background())
	daemon := daemon.New(
		daemonCtx,
		daemonAndHandlersChan,
		daemonAndWorkersChan,
		watcherTicker,
	)

	// make synchronizer
	syncCtx, syncCancel := context.WithCancel(context.Background())
	// syncTicker := time.NewTicker(time.Second * 10)
	synchronizer := synchronizer.NewSynchronizer(syncCtx, workersAndSyncChan, syncTicker)

	// make waitgroups
	var workersWg sync.WaitGroup
	var syncWg sync.WaitGroup
	var daemonWg sync.WaitGroup

	return &app{
		HttpServer:               &server,
		ChanforDaemonAndHandlers: daemonAndHandlersChan,
		Daemon:                   daemon,
		DaemonWg:                 &daemonWg,
		DaemonCtx:                daemonCtx,
		DaemonCtxCancel:          cancel,
		workersWg:                &workersWg,
		syncWg:                   &syncWg,
		syncCancel:               syncCancel,
		workerCancel:             workerCancel,
		workers:                  workers,
		synchronizer:             synchronizer,
		daemonAndWorkersChan:     daemonAndWorkersChan,
		workersAndSyncChan:       workersAndSyncChan,
	}
}

func (a *app) Run() {

	go a.startHttpServer()
	go a.startWorkers()
	go a.startSynchronizer()
	go a.startDaemon()

	log.Println("http server has started at port " + a.HttpServer.Addr)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)
	signal := <-sigChan

	log.Printf("shutdown signal received : %v", signal.String())

	a.shutdown()
}

func (a *app) startHttpServer() {

	if err := a.HttpServer.ListenAndServe(); err != nil {
		if errors.Is(err, http.ErrServerClosed) {
			return
		}
		log.Fatal(fmt.Errorf("failed to start http server : %w", err))
	}
}

func (a *app) startDaemon() {

	a.DaemonWg.Add(1)
	go a.Daemon.Start(a.DaemonWg)
}

func (a *app) startWorkers() {
	for _, worker := range a.workers {
		a.workersWg.Add(1)
		go worker.Start(a.workersWg)
	}

	log.Println("workers have started")
}

func (a *app) startSynchronizer() {
	a.syncWg.Add(1)
	go a.synchronizer.Start(a.syncWg)
}

func (a *app) shutdown() {

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.HttpServer.Shutdown(ctx); err != nil {
		log.Fatal(fmt.Errorf("failed to shutdown http server : %w", err))
	}

	log.Println("http sever has shutdown")

	a.DaemonCtxCancel()

	a.syncCancel()
	a.workerCancel()

	a.DaemonWg.Wait()
	log.Println("daemon has stopped")
	a.workersWg.Wait()
	log.Println("workers have stopped")
	a.syncWg.Wait()
	log.Println("synchronizer has stopped")

	writeToFilesWatching(store.PathWithIds)
	log.Println("wrote to files_watching.txt")

	close(a.ChanforDaemonAndHandlers)
	close(a.daemonAndWorkersChan)
	close(a.workersAndSyncChan)

	log.Println("daemon has stopped")
}

func writeToFilesWatching(paths map[string]string) {

	var path string

	for id, v := range paths {
		path = v + "--" + id + "]]"
	}

	err := os.WriteFile("../../files_watching.txt", []byte(path), 0644)
	if err != nil {
		fmt.Println("failed to write to files_watching.txt : %w", err)
	}
}
