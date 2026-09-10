package watchersmanager

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sync"
	"time"

	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/logger"
	"github.com/sakamoto-max/diablod/internals/store"
	"github.com/sakamoto-max/diablod/internals/watcher"
)

var (
	ErrAlrWatching = errors.New("already watching the path")
	ErrNotWatching = errors.New("not watching the path")
)

type WatchersManager struct {
	Ctx           context.Context
	watchersData  map[string]domain.WatcherData
	watchersChan  chan []domain.EventData
	daemonChan    chan domain.WatcherOperation
	workersChan   chan<- domain.EventData
	watcherTicker *time.Ticker
	managerCtx    context.Context
	managerCancel context.CancelFunc
	managerWg     *sync.WaitGroup
	store         *store.Store
	logger        *logger.Logger
}

func New(ctx context.Context, workersChan chan<- domain.EventData, daemonChan chan domain.WatcherOperation, watcherTicker *time.Ticker, store *store.Store, logger *logger.Logger) *WatchersManager {
	watchersData := make(map[string]domain.WatcherData)
	watchersChan := make(chan []domain.EventData, 100)
	managerCtx, managerCancel := context.WithCancel(context.Background())
	var managerWg sync.WaitGroup

	return &WatchersManager{
		Ctx:           ctx,
		watchersData:  watchersData,
		watchersChan:  watchersChan,
		daemonChan:    daemonChan,
		watcherTicker: watcherTicker,
		managerCtx:    managerCtx,
		managerCancel: managerCancel,
		managerWg:     &managerWg,
		workersChan:   workersChan,
		store:         store,
		logger:        logger,
	}
}

func (w *WatchersManager) Start(wg *sync.WaitGroup) {
	defer wg.Done()

	w.logger.Info("watchers manager has started")

	w.RestartWatchers()

	w.managerWg.Add(1)

	go w.ManageDataFromWatchers(w.managerCtx, w.managerWg)

	for {
		select {
		case <-w.Ctx.Done():
			w.logger.Info("stopping the watchers manager")
			w.Stop()
			return
		case job := <-w.daemonChan:
			switch job.Operation {

			case "watch":

				w.logger.Infof("received a request to watch %v", job.Path)

				resp, err := w.StartNewWatcher(job.Path)
				if err != nil {
					w.daemonChan <- domain.WatcherOperation{
						Error: err,
					}

					w.logger.Infof("request fullfilled got error : %v", err)

					continue
				}

				w.SendDataToWorkers(resp.Data)

				w.daemonChan <- domain.WatcherOperation{
					WatcherResponse: resp.Response,
				}

			case "unwatch":

				w.logger.Infof("received a request to unwatch %v", job.Path)

				err := w.StopWatcher(job.Path)
				if err != nil {
					w.daemonChan <- domain.WatcherOperation{
						Error: err,
					}
					continue
				}

				w.daemonChan <- domain.WatcherOperation{
					WatcherResponse: fmt.Sprintf("stopped Watching the path : %v", job.Path),
				}
			}

			w.logger.Info("request fullfilled send data to daemon")

		}

	}
}

func (w *WatchersManager) Stop() {
	w.logger.Info("stopping all the watchers")
	w.StopAllWatchers()
	w.logger.Info("all the watchers have stopped")

	w.logger.Info("stopping the data manager")
	w.managerCancel()
	w.managerWg.Wait()
	w.logger.Info("the data manager of watchers have stopped")
	close(w.watchersChan)
}

func (w *WatchersManager) SendDataToWorkers(events []domain.EventData) {

	for _, event := range events {
		w.workersChan <- event
	}
}

func (w *WatchersManager) StartNewWatcher(path string) (domain.NewWatcherResp, error) {

	w.logger.Infof("starting new watcher for path : %v", path)

	watching := w.checkIfAlreadyWatching(path)
	if watching {
		return domain.NewWatcherResp{}, ErrAlrWatching
	}

	var wg sync.WaitGroup

	id := w.store.AddNewFileToWatching(path)

	allFilesMd, err := w.WalkDir(path)
	if err != nil {
		return domain.NewWatcherResp{}, err
	}

	rootName := allFilesMd.AllFiles[0].Name

	watcherConfig := watcher.WatcherConfig{
		Id:        id,
		AllFiles:  allFilesMd.AllFiles,
		EventChan: w.watchersChan,
		Ticker:    w.watcherTicker,
		Logger:    w.logger,
	}

	Ctx, cancel := context.WithCancel(context.Background())
	w.watchersData[id] = domain.WatcherData{
		Cancel: cancel,
		Wg:     &wg,
	}

	watcher, err := watcher.New(Ctx, watcherConfig)
	if err != nil {
		return domain.NewWatcherResp{}, fmt.Errorf("failed to make the watcher for path %v : %w", path, err)
	}

	wg.Add(1)
	go watcher.Start(&wg)

	var resp domain.NewWatcherResp

	resp.Response = fmt.Sprintf("diablo has started watching %v", rootName)

	for _, eachPath := range allFilesMd.OnlyFileTypes {
		resp.Data = append(resp.Data, domain.EventData{
			RootName: rootName,
			Name:     domain.NewSuite,
			Path:     eachPath.Path,
			FileType: eachPath.Type,
		})
	}

	for _, eachPath := range allFilesMd.OnlyDirTypes {
		resp.Data = append(resp.Data, domain.EventData{
			RootName: rootName,
			Name:     domain.NewSuite,
			Path:     eachPath.Path,
			FileType: eachPath.Type,
		})
	}

	return resp, nil
}
func (w *WatchersManager) checkIfAlreadyWatching(path string) bool {

	w.logger.Infof("checking if path %v is already watching", path)

	return w.store.AlreadyWatching(path)
}

func (w *WatchersManager) StopWatcher(path string) error {

	watching := w.checkIfAlreadyWatching(path)
	if !watching {
		return ErrNotWatching
	}

	id := w.store.GetWatcherId(path)
	watcherData := w.watchersData[id]
	watcherData.Cancel()
	watcherData.Wg.Wait()

	w.store.RemoveFromFilesWatching(path)
	delete(w.watchersData, id)
	return nil
}

func (w *WatchersManager) StopAllWatchers() {
	for _, watcherData := range w.watchersData {
		watcherData.Cancel()
		watcherData.Wg.Wait()
	}
}

func (w *WatchersManager) RestartWatchers() {

	w.logger.Info("restarting the watchers")

	pathsWithIds := w.store.GetAllFilesWatching()

	if len(pathsWithIds) > 0 {
		for path, id := range pathsWithIds {

			w.logger.Infof("restarting watcher for path %v and id %v", path, id)

			Ctx, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup

			w.watchersData[id] = domain.WatcherData{
				Cancel: cancel,
				Wg:     &wg,
			}

			allFilesMd, err := w.WalkDir(path)
			if err != nil {
				// w.daemonChan <- domain.WatcherOperation{
				// 	Error: err,
				// }
				// continue
				// todo
			}

			watcherConfig := watcher.WatcherConfig{
				Id: id,
				AllFiles:  allFilesMd.AllFiles,
				EventChan: w.watchersChan,
				Ticker:    w.watcherTicker,
				Logger:    w.logger,
			}

			watcher, err := watcher.New(Ctx, watcherConfig)
			if err != nil {
				// todo
			}

			wg.Add(1)
			go watcher.Start(&wg)

			w.logger.Infof("the watcher for path %v has restarted", path)
		}
		w.logger.Info("all watchers are restarted")
		return
	} else {
		w.logger.Info("not watching any files")
	}

}

func (w *WatchersManager) ManageDataFromWatchers(Ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	w.logger.Info("started watching data from watchers")
	for {
		select {
		case <-Ctx.Done():
			w.logger.Info("draining all the data from the watchers queue")
			for {
				select {
				case data := <-w.watchersChan:
					w.SendDataToWorkers(data)
				default:
					w.logger.Info("all the data from the watchers queue is drained")
					return
				}
			}

		case data := <-w.watchersChan:
			w.SendDataToWorkers(data)
		}
	}
}

// returns all the paths in the directory and the paths which are of type file
func (w *WatchersManager) WalkDir(path string) (*domain.WalkedDir, error) {

	w.logger.Infof("walking the directory : %v", path)

	var onlyDirTypes []domain.FilesMd
	var allFiles []domain.FilesMd
	var onlyFileTypes []domain.FilesMd

	err := filepath.WalkDir(path, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}

		if d.IsDir() {
			allFiles = append(allFiles, domain.FilesMd{
				Name: d.Name(),
				Path: path,
				Type: "dir",
			})
			onlyDirTypes = append(onlyDirTypes, domain.FilesMd{
				Name: d.Name(),
				Path: path,
				Type: "dir",
			})
		}

		if !d.IsDir() {
			allFiles = append(allFiles, domain.FilesMd{
				Name: d.Name(),
				Path: path,
				Type: "file",
			})

			onlyFileTypes = append(onlyFileTypes, domain.FilesMd{
				Path: path,
				Type: "file",
			})
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to walk the directory %v : %w", path, err)
	}

	w.logger.Infof("completed walking the directory : %v", path)

	return &domain.WalkedDir{
		AllFiles:      allFiles,
		OnlyFileTypes: onlyFileTypes,
		OnlyDirTypes:  onlyDirTypes,
	}, nil
}
