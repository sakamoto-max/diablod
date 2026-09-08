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
	"github.com/sakamoto-max/diablod/internals/syncengine"
	"github.com/sakamoto-max/diablod/internals/workers"
)

type app struct {
	HttpServer *http.Server
	Daemon     *daemon.Daemon
	workers    []*workers.Worker
	// synchronizer             *synchronizer.Synchronizer\
	syncEngine               *syncengine.SyncEngine
	ChanforDaemonAndHandlers chan dto.Http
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

	createLogsFile()
	createFilesWatching()

	store.Init()

	daemonAndHandlersChan := make(chan dto.Http, 1)
	daemonAndWorkersChan := make(chan domain.EventData, config.WorkersConfig.NumberOfWorkers*2)
	workersAndSyncChan := make(chan domain.EventData, config.WorkersConfig.NumberOfWorkers*2)

	// make http server
	handler := handler.New(daemonAndHandlersChan)
	router := router.New(handler)

	server := http.Server{
		Addr:    ":" + config.HTTP.Port,
		Handler: router,
	}

	daemonCtx, daemonCancel := context.WithCancel(context.Background())

	// make workers
	workers := workers.MakeWorkers(config.WorkersConfig.NumberOfWorkers, daemonAndWorkersChan, workersAndSyncChan)

	watcherTicker := time.NewTicker(time.Second * time.Duration(config.WatcherConfig.TickerTimeInSeconds))
	syncTicker := time.NewTicker(time.Second * time.Duration(config.SynchronizerConfig.TickerTimeInSeconds))

	// make daemon
	numberOfWorkersForSuitesManager := config.WorkersConfig.NumberOfWorkers
	daemon := daemon.New(
		daemonCtx,
		daemonAndHandlersChan,
		daemonAndWorkersChan,
		watcherTicker,
		numberOfWorkersForSuitesManager,
		config,
	)

	syncCtx, syncCancel := context.WithCancel(context.Background())
	syncEngine := syncengine.New(syncCtx, workersAndSyncChan, syncTicker, config.LambdaConfig.Host, config.LambdaConfig.Port)

	// make waitgroups
	var workersWg sync.WaitGroup
	var syncWg sync.WaitGroup
	var daemonWg sync.WaitGroup

	return &app{
		HttpServer:               &server,
		ChanforDaemonAndHandlers: daemonAndHandlersChan,
		Daemon:                   daemon,
		DaemonWg:                 &daemonWg,
		DaemonCtxCancel:          daemonCancel,
		syncCancel:               syncCancel,
		syncWg:                   &syncWg,
		workersWg:                &workersWg,
		workers:                  workers,
		syncEngine:               syncEngine,
		daemonAndWorkersChan:     daemonAndWorkersChan,
		workersAndSyncChan:       workersAndSyncChan,
	}
}

func (a *app) Run() {

	go a.startSyncEngine()
	go a.startWorkers()
	go a.startDaemon()
	go a.startHttpServer()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)
	signal := <-sigChan

	log.Printf("shutdown signal received : %v", signal.String())

	a.shutdown()
}

func (a *app) startHttpServer() {

	log.Println("http server has started at port " + a.HttpServer.Addr)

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

func (a *app) startSyncEngine() {
	a.syncWg.Add(1)
	go a.syncEngine.Start(a.syncWg)
}

func (a *app) shutdown() {

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.HttpServer.Shutdown(ctx); err != nil {
		log.Fatal(fmt.Errorf("failed to shutdown http server : %w", err))
	}

	log.Println("http sever has shutdown")

	// stop daemon
	a.DaemonCtxCancel()
	a.DaemonWg.Wait()
	log.Println("daemon has stopped")

	// stop workers
	close(a.daemonAndWorkersChan)
	a.workersWg.Wait()
	log.Println("workers have stopped")

	// stop synchronizer
	a.syncCancel()
	a.syncWg.Wait()
	log.Println("synchronizer has stopped")

	writeToFilesWatching(store.PathWithIds)
	log.Println("wrote to files_watching.txt")

	close(a.ChanforDaemonAndHandlers)
	close(a.workersAndSyncChan)

	log.Println("diablo has stopped")
}

func writeToFilesWatching(paths map[string]string) {

	path := ""

	for eachPath, id := range paths {
		path = path + eachPath + "--" + id + "]]"
	}

	err := os.WriteFile("../../files_watching.txt", []byte(path), 0644)
	if err != nil {
		fmt.Println("failed to write to files_watching.txt : %w", err)
	}
}

func createFilesWatching() {
	osFile, err := os.OpenFile("../../files_watching.txt", os.O_CREATE, os.ModePerm)
	if err != nil {
		log.Fatalf("failed to create files_watching : %v", err)
	}

	osFile.Close()
}

func createLogsFile() {
	osFile, err := os.OpenFile("../../logs.txt", os.O_CREATE, os.ModePerm)
	if err != nil {
		log.Fatalf("failed to create logs.txt : %v", err)
	}

	osFile.Close()
}
