package watchersmanager

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"path/filepath"
	"sync"
	"time"

	"github.com/sakamoto-max/diablod/internals/domain"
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
}

func New(ctx context.Context, workersChan chan<- domain.EventData, daemonChan chan domain.WatcherOperation, watcherTicker *time.Ticker) *WatchersManager {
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
	}
}

func (w *WatchersManager) Start(wg *sync.WaitGroup) {
	defer wg.Done()

	log.Println("the watchers manager has started")

	w.RestartWatchers()

	w.managerWg.Add(1)

	go w.ManageDataFromWatchers(w.managerCtx, w.managerWg)

	fmt.Println("starting the loop")

	for {
		select {
		case <-w.Ctx.Done():
			log.Println("stopping the watchers manager")
			w.Stop()
			return
		case job := <-w.daemonChan:
			switch job.Operation {

			case "watch":

				log.Printf("received a request to watch %v", job.Path)

				resp, err := w.StartNewWatcher(job.Path)
				if err != nil {
					w.daemonChan <- domain.WatcherOperation{
						Error: err,
					}

					log.Printf("request fullfilled got error : %v", err)

					continue
				}

				w.SendDataToWorkers(resp.Data)

				w.daemonChan <- domain.WatcherOperation{
					WatcherResponse: resp.Response,
				}

				log.Println("request fullfilled send data to daemon")

			case "unwatch":

				log.Printf("received a request to unwatch %v", job.Path)

				err := w.StopWatcher(job.Path)
				if err != nil {
					w.daemonChan <- domain.WatcherOperation{
						Error: err,
					}

					log.Printf("request fullfilled got error : %v", err)
					continue
				}

				w.daemonChan <- domain.WatcherOperation{
					WatcherResponse: fmt.Sprintf("stopped Watching the path : %v", job.Path),
				}
				log.Println("request fullfilled send data to daemon")

			}

		}

	}
}

func (w *WatchersManager) Stop() {
	log.Println("stopping all the watchers")
	w.StopAllWatchers()
	log.Println("all the watchers have stopped")

	log.Println("stopping the data manager")
	w.managerCancel()
	w.managerWg.Wait()
	log.Println("the data manager of watchers have stopped")
	close(w.watchersChan)
}

func (w *WatchersManager) SendDataToWorkers(events []domain.EventData) {
	for _, event := range events {
		w.workersChan <- event
	}

	log.Println("sent data to workers")
}

func (w *WatchersManager) StartNewWatcher(path string) (domain.NewWatcherResp, error) {

	watching := w.checkIfAlreadyWatching(path)
	if watching {
		return domain.NewWatcherResp{}, ErrAlrWatching
	}

	responseChan := make(chan domain.WatcherResp, 1)

	var wg sync.WaitGroup

	Ctx, cancel := context.WithCancel(context.Background())

	id := store.AddNewFileToWatching(path)

	w.watchersData[id] = domain.WatcherData{
		Cancel: cancel,
		Wg:     &wg,
	}

	allFilePaths, pathsOfTypeFile, pathsOfTypeDir := WalkDir(path)

	rootName := allFilePaths[0].Name

	watcherConfig := watcher.WatcherConfig{
		Id:         id,
		CreateChan: responseChan,
		AllFiles:   allFilePaths,
		EventChan:  w.watchersChan,
		Ticker:     w.watcherTicker,
	}

	wg.Add(1)

	go watcher.New(Ctx, watcherConfig).Start(&wg)

	watcherResp := <-responseChan

	close(responseChan)

	if watcherResp.Err != nil {
		return domain.NewWatcherResp{}, watcherResp.Err
	}

	var resp domain.NewWatcherResp

	resp.Response = watcherResp.Response

	for _, eachPath := range pathsOfTypeFile {
		resp.Data = append(resp.Data, domain.EventData{
			RootName: rootName,
			Name:     domain.NewSuite,
			Path:     eachPath.Path,
			FileType: eachPath.Type,
		})
	}

	for _, eachPath := range pathsOfTypeDir {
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
	_, ok := store.PathWithIds[path]
	if !ok {
		return false
	}

	return true
}

// start a new watcher

func (w *WatchersManager) StopWatcher(path string) error {

	watching := w.checkIfAlreadyWatching(path)
	if !watching {
		return ErrNotWatching
	}

	id := store.GetId(path)
	watcherData := w.watchersData[id]
	watcherData.Cancel()
	watcherData.Wg.Wait()

	store.RemoveFromFilesWatching(path)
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

	log.Println("restarting the watchers")

	if len(store.PathWithIds) > 0 {
		for path, id := range store.PathWithIds {

			log.Printf("restarting watcher for path %v and id %v", path, id)

			Ctx, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup

			w.watchersData[id] = domain.WatcherData{
				Cancel: cancel,
				Wg:     &wg,
			}

			allPaths, _, _ := WalkDir(path)

			responseChan := make(chan domain.WatcherResp, 1)

			watcherConfig := watcher.WatcherConfig{
				Id:         id,
				CreateChan: responseChan,
				AllFiles:   allPaths,
				EventChan:  w.watchersChan,
				Ticker:     w.watcherTicker,
			}

			wg.Add(1)
			go watcher.New(Ctx, watcherConfig).Start(&wg)

			watcherResp := <-responseChan
			close(responseChan)

			if watcherResp.Err != nil {
				log.Println(watcherResp.Err.Error())
				continue
			}

			log.Println(watcherResp.Response)
		}
		log.Println("all watchers are restarted")
		return
	} else {
		log.Println("not watching any files")
	}

}

func (w *WatchersManager) ManageDataFromWatchers(Ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	log.Println("started watching data from watchers")
	for {
		select {
		case <-Ctx.Done():
			log.Println("draining all the data from the watchers queue")
			for {
				select {
				case data := <-w.watchersChan:
					w.SendDataToWorkers(data)
				default:
					log.Println("all the data from the watchers queue is drained")
					return
				}
			}

		case data := <-w.watchersChan:
			w.SendDataToWorkers(data)
		}
	}
}

// returns all the paths in the directory and the paths which are of type file
func WalkDir(path string) ([]domain.FilesMd, []domain.FilesMd, []domain.FilesMd) {

	var onlyDirTypes []domain.FilesMd
	var allFiles []domain.FilesMd
	var onlyFileTypes []domain.FilesMd

	err := filepath.WalkDir(path, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			log.Panicf("error walking the directory in callback func : %v", err)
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
		log.Panicf("error walking the directory : %v", err)
	}

	return allFiles, onlyFileTypes, onlyDirTypes
}
