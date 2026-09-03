package daemon

import (
	"context"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/sakamoto-max/diablod/internals/client"
	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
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
}

func New(ctx context.Context, HttpChan chan dto.Http, workersChan chan<- domain.EventData, watcherTicker *time.Ticker, numberOfWorkers int) *Daemon {

	// watcherManagerChan := make(chan domain.WatcherOperation, 1)
	watcherManagerChan := make(chan domain.WatcherOperation)
	// watchersManagerConfig := domain.WatchersManagerConfig{
	// 	DeamonChan:     watcherManagerChan,
	// 	WatchersTicker: watcherTicker,
	// }
	var watcherManagerWg sync.WaitGroup

	watchersManagerCtx, watchersManagerCancel := context.WithCancel(context.Background())
	// watcherCtx, watcherCancel := context.WithCancel(ctx)

	watchersManager := watchersmanager.New(watchersManagerCtx, workersChan, watcherManagerChan, watcherTicker)

	suitesManager := suitesmanager.New(numberOfWorkers)

	client := client.New()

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
	}
}

func (d *Daemon) Start(wg *sync.WaitGroup) {

	defer wg.Done()
	log.Println("daemon has started")

	data, err := d.client.GetDataFromLambda()
	if err != nil {
		log.Printf("failed to get data from lambda : %v", err)
		// handle error
	}

	if len(data) > 0 {
		log.Println("got updates from the remote server")
		d.suitesManager.UpdateSuites(dto.ToDomainEvents(data))
	} else {
		log.Println("got no new updates from the remote server")
	}

	d.watchersManagerWg.Add(1)
	go d.watchersManager.Start(d.watchersManagerWg)

	for {
		select {
		case <-d.ShutdownCtx.Done():
			log.Println("shutdown signal received in daemon")
			d.stop()
			return
		case input := <-d.HttpChan:

			switch input.Operation {
			case "sync":
				// todo

			case "status":

				response := d.Status()

				d.HttpChan <- dto.Http{
					Status: *response,
				}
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

	d.watchersManagerCancel()
	log.Println("sent cancel")
	d.watchersManagerWg.Wait()
}

func (d *Daemon) Status() *dto.StatusResp {

	connectedToLambda := "yes"

	httpClient := http.Client{}
	req, err := http.NewRequest("GET", "http://localhost:3334/status", nil)
	if err != nil {
		log.Println("failed to create new request to find the whether connected to lambda or not : %w", err)
		connectedToLambda = "no"
	}

	_, err = httpClient.Do(req)
	if err != nil {
		log.Println("failed to send request to lambda : %w", err)
		connectedToLambda = "no"
	}

	response := dto.StatusResp{
		DeamonStatus:      "running",
		FilesWatching:     store.GetFilesWatching(),
		ConnectedToLambda: connectedToLambda,
	}

	return &response
}
