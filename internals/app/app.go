package app

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/sakamoto-max/diablod/internals/logger"
	"github.com/sakamoto-max/diablod/internals/router"
	"github.com/sakamoto-max/diablod/internals/store"
	"github.com/sakamoto-max/diablod/internals/syncengine"
	"github.com/sakamoto-max/diablod/internals/workers"
)

type app struct {
	HttpServer               *http.Server
	Daemon                   *daemon.Daemon
	workers                  []*workers.Worker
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
	store                    *store.Store
	logger                   *logger.Logger
}

func NewApp(config *config.Config) *app {

	// createLogsFile(logger)
	createSetupFile(config.Logger)
	createFilesWatching(config.Logger)
	createShaFile(config.Logger)

	store, err := store.New(config.Logger)
	if err != nil {
		config.Logger.Fatalf("failed to create store : %v", err)
	}

	daemonAndHandlersChan := make(chan dto.Http, 1)
	daemonAndWorkersChan := make(chan domain.EventData, config.WorkersConfig.NumberOfWorkers*2)
	workersAndSyncChan := make(chan domain.EventData, config.WorkersConfig.NumberOfWorkers*2)

	// make http server
	server := makeHttpServer(daemonAndHandlersChan, config, config.Logger)

	daemonCtx, daemonCancel := context.WithCancel(context.Background())

	// make workers
	workers := workers.MakeWorkers(config.WorkersConfig.NumberOfWorkers, daemonAndWorkersChan, workersAndSyncChan, store, config.Logger)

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
		store,
		config.Logger,
	)

	syncCtx, syncCancel := context.WithCancel(context.Background())
	syncEngine := syncengine.New(syncCtx, workersAndSyncChan, syncTicker, config.LambdaConfig.Host, config.LambdaConfig.Port, config.Logger, store)

	// make waitgroups
	var workersWg sync.WaitGroup
	var syncWg sync.WaitGroup
	var daemonWg sync.WaitGroup

	return &app{
		HttpServer:               server,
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
		store:                    store,
		logger:                   config.Logger,
	}
}

func makeHttpServer(daemonAndHandlersChan chan dto.Http, config *config.Config, logger *logger.Logger) *http.Server {

	logger.Info("making http server")

	handler := handler.New(daemonAndHandlersChan)
	router := router.New(handler)

	server := http.Server{
		Addr:    ":" + config.HTTP.Port,
		Handler: router,
	}

	logger.Infof("http server is made at port %v", config.HTTP.Port)

	return &server
}

func (a *app) Run() {

	go a.startSyncEngine()
	go a.startWorkers()
	go a.startDaemon()
	go a.startHttpServer()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)
	signal := <-sigChan

	a.logger.Infof("shutdown signal received : %v", signal.String())

	a.shutdown()
}

func (a *app) startHttpServer() {

	a.logger.Info("http server has started at port " + a.HttpServer.Addr)

	if err := a.HttpServer.ListenAndServe(); err != nil {
		if errors.Is(err, http.ErrServerClosed) {
			return
		}
		a.logger.Fatalf("failed to start http server : %w", err)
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
}

func (a *app) startSyncEngine() {
	a.syncWg.Add(1)
	go a.syncEngine.Start(a.syncWg)
}

func (a *app) shutdown() {

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.HttpServer.Shutdown(ctx); err != nil {
		a.logger.Fatalf("failed to shutdown http server : %w", err)
	}

	a.logger.Info("http sever has shutdown")

	// stop daemon
	a.DaemonCtxCancel()
	a.DaemonWg.Wait()
	a.logger.Info("daemon has stopped")

	// stop workers
	close(a.daemonAndWorkersChan)
	a.workersWg.Wait()
	a.logger.Info("workers have stopped")

	// stop synchronizer
	a.syncCancel()
	a.syncWg.Wait()
	a.logger.Info("synchronizer has stopped")

	writeToFilesWatching(a.store.GetAllFilesWatching())
	writeToShaFiles(a.store.GetAllShas())
	writeToSetup(a.store.GetDaemonId(), a.store.GetToken())
	a.logger.Info("wrote to files")

	close(a.ChanforDaemonAndHandlers)
	close(a.workersAndSyncChan)

	a.logger.Info("diablo has stopped")
}

func writeToSetup(clientId string, tkn string) {
	data := fmt.Sprintf("%v--%v", clientId, tkn)

	err := os.WriteFile("../../setup.txt", []byte(data), 0644)
	if err != nil {
		fmt.Println("failed to write to setup.txt : %w", err)
	}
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

func writeToShaFiles(pathsWithSha map[string]string) {

	data := ""

	for path, sha := range pathsWithSha {
		data = data + path + "--" + sha + "]]"
	}

	err := os.WriteFile("../../sha.txt", []byte(data), 0644)
	if err != nil {
		fmt.Println("failed to write to sha.txt : %w", err)
	}
}

func createFilesWatching(logger *logger.Logger) {
	logger.Info("creating files_watching.txt")

	osFile, err := os.OpenFile("../../files_watching.txt", os.O_CREATE, os.ModePerm)
	if err != nil {
		logger.Fatalf("failed to create files_watching : %v", err)
	}

	osFile.Close()

	logger.Infof("files_watching is created")
}

func createSetupFile(logger *logger.Logger) {

	logger.Info("creating setup.txt")

	osFile, err := os.OpenFile("../../setup.txt", os.O_CREATE, os.ModePerm)
	if err != nil {
		logger.Fatalf("failed to create setup.txt : %v", err)
	}

	osFile.Close()

	logger.Infof("setup.txt is created")
}

func createShaFile(logger *logger.Logger) {

	logger.Info("creating sha.txt")

	osFile, err := os.OpenFile("../../sha.txt", os.O_CREATE, os.ModePerm)
	if err != nil {
		logger.Fatalf("failed to create sha.txt : %v", err)
	}

	osFile.Close()

	logger.Infof("sha.txt is created")
}
