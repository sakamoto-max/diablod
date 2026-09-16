package daemon

import (
	"context"
	"path/filepath"
	"sync"
	"time"

	"github.com/sakamoto-max/diablod/internals/client"
	"github.com/sakamoto-max/diablod/internals/config"
	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
	"github.com/sakamoto-max/diablod/internals/logger"
	"github.com/sakamoto-max/diablod/internals/store"
	"github.com/sakamoto-max/diablod/internals/suitesmanager"
	"github.com/sakamoto-max/diablod/internals/watchersmanager"
)

type Daemon struct {
	watchersManager       *watchersmanager.WatchersManager
	watchersManagerWg     *sync.WaitGroup
	watchersManagerCancel context.CancelFunc
	suitesManager         *suitesmanager.SuiteManager
	watcherManagerChan    chan domain.WatcherOperation
	client                *client.Client
	HttpChan              chan dto.Http
	ShutdownCtx           context.Context
	WorkersChan           chan<- domain.EventData
	store                 *store.Store
	logger                *logger.Logger
	registrationCode      string
}

func New(ctx context.Context, HttpChan chan dto.Http, workersChan chan<- domain.EventData, watcherTicker *time.Ticker, numberOfWorkers int, config *config.Config, store *store.Store, logger *logger.Logger) *Daemon {

	watcherManagerChan := make(chan domain.WatcherOperation)

	var watcherManagerWg sync.WaitGroup

	watchersManagerCtx, watchersManagerCancel := context.WithCancel(context.Background())

	watchersManager := watchersmanager.New(watchersManagerCtx, workersChan, watcherManagerChan, watcherTicker, store, logger)

	suitesManager := suitesmanager.New(numberOfWorkers, store, logger)

	client := client.New(config, logger)

	return &Daemon{
		watchersManager:       watchersManager,
		watcherManagerChan:    watcherManagerChan,
		watchersManagerWg:     &watcherManagerWg,
		watchersManagerCancel: watchersManagerCancel,
		HttpChan:              HttpChan,
		ShutdownCtx:           ctx,
		WorkersChan:           workersChan,
		client:                client,
		suitesManager:         suitesManager,
		logger:                logger,
		store:                 store,
		registrationCode:      config.RegistrationCode,
	}
}

func (d *Daemon) Start(wg *sync.WaitGroup) {

	defer wg.Done()
	d.logger.Info("daemon has started")

	if d.store.GetDaemonId() == "" && d.store.GetToken() == "" {
		d.RegisterWithLambda()
	} else {
		d.SyncWithLambda()
	}

	d.watchersManagerWg.Add(1)
	go d.watchersManager.Start(d.watchersManagerWg)

	for {
		select {
		case <-d.ShutdownCtx.Done():
			d.logger.Info("shutdown signal received in daemon")
			d.stop()
			return
		case input := <-d.HttpChan:

			switch input.Operation {
			case "sync":
				err := d.Sync(input.SuiteName, input.Path)
				if err != nil {
					d.HttpChan <- dto.Http{Response: err.Error()}
					continue
				}

				d.HttpChan <- dto.Http{Response: "synced"}
			case "status":

				response := d.Status()

				d.HttpChan <- dto.Http{
					Status: *response,
				}
			case "unwatch":
				response, err := d.SendToWatchersManager(input.Operation, input.Path)
				if err != nil {
					d.HttpChan <- dto.Http{Response: err.Error()}
					continue
				}

				err = d.client.SendUnwatch(d.store.GetSuiteName(input.Path), d.store.GetDaemonId())
				if err != nil {
					d.HttpChan <- dto.Http{Response: err.Error()}
					continue
				}

				d.HttpChan <- dto.Http{Response: response}

			default:

				response, err := d.SendToWatchersManager(input.Operation, input.Path)
				if err != nil {
					d.HttpChan <- dto.Http{Response: err.Error()}
					continue
				}

				d.HttpChan <- dto.Http{Response: response}
			}
		}
	}
}

func (d *Daemon) RegisterWithLambda() {
	d.logger.Info("daemon havent registered with the remoter server yet")

	d.logger.Info("registering with the remote server")

	idAndTkn, err := d.client.Register(d.registrationCode)
	if err != nil {
		d.logger.Errorf("failed to register to the remote server : %v", err)
	}

	d.logger.Infof("daemon has registered with the remote server with id : %v", idAndTkn.ClientId)

	d.store.SetDaemonId(idAndTkn.ClientId)
	d.store.SetToken(idAndTkn.Token)
}

func (d *Daemon) SyncWithLambda() {
	data, err := d.client.GetUpdates(d.store.GetToken())
	if err != nil {
		d.logger.Errorf("failed to get data from lambda : %v", err)
	}

	if len(data.Events) > 0 {
		d.logger.Info("got updates from the remote server")

		d.suitesManager.UpdateSuites(dto.ToDomainEvents(data.Events))

		d.logger.Info("suites have been synced with the remote server")

		err = d.client.SendSynced(d.store.GetToken())
		if err != nil {
			d.logger.Errorf("failed to send synced request to the remote server : %v", err)
		}
	} else {
		d.logger.Info("got no new updates from the remote server")
	}
}

func (d *Daemon) SendToWatchersManager(operation string, path string) (string, error) {

	d.watcherManagerChan <- domain.WatcherOperation{
		Operation: operation,
		Path:      path,
	}

	response := <-d.watcherManagerChan

	if response.Error != nil {
		return "", response.Error
	}

	return response.WatcherResponse, nil

}

func (d *Daemon) stop() {

	d.logger.Info("stopping the watcher manager")

	d.watchersManagerCancel()
	d.watchersManagerWg.Wait()
}

func (d *Daemon) Status() *dto.StatusResp {

	connectedToLambda := d.client.IsConnectedToLambda(d.store.GetToken())

	response := dto.StatusResp{
		DeamonStatus:      "running",
		FilesWatching:     d.store.GetFilesWatching(),
		ConnectedToLambda: connectedToLambda,
	}

	return &response
}

func (d *Daemon) Sync(suiteName string, parentPath string) error {

	suite, err := d.client.GetSuite(suiteName, d.store.GetToken())
	if err != nil {
		return err
	}

	d.suitesManager.CreateSuite(parentPath, *suite)

	path := filepath.Join(parentPath, suiteName)

	resp, err := d.watchersManager.StartNewWatcher(path)
	if err != nil {
		d.logger.Errorf("failed to start new watcher : %v", err)
	}

	d.logger.Info(resp.Response)

	return nil
}
