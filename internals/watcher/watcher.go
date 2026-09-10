package watcher

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/logger"
)

type WatcherConfig struct {
	Id         string
	// CreateChan chan domain.WatcherResp
	AllFiles   []domain.FilesMd
	EventChan  chan []domain.EventData
	Ticker     *time.Ticker
	Logger     *logger.Logger
}

type Watcher struct {
	Md          watcherMd
	eventMaps   eventMaps
	daemonChans daemonChans
	ticker      *time.Ticker
	senderWg    *sync.WaitGroup
	fsWatcher   *fsnotify.Watcher
	filesMd     map[string]domain.FilesMd
	logger      *logger.Logger
}

type watcherMd struct {
	id       string
	rootName string
	ctx      context.Context
}

type eventMaps struct {
	createEvents     map[string]domain.EventData
	writeEvents      map[string]domain.EventData
	deleteEvents     map[string]domain.EventData
	renameEvents     map[string]domain.EventData
	tempRenameEvents map[string]struct{}
}

type daemonChans struct {
	createChan chan domain.WatcherResp
	eventChan  chan []domain.EventData
}

func New(ctx context.Context, config WatcherConfig) (*Watcher, error) {

	watcherMd := watcherMd{
		id:       config.Id,
		rootName: config.AllFiles[0].Name,
		ctx:      ctx,
	}

	filesMd := make(map[string]domain.FilesMd)

	for _, eachFile := range config.AllFiles {
		filesMd[eachFile.Path] = eachFile
	}

	eventMaps := eventMaps{
		createEvents:     make(map[string]domain.EventData),
		writeEvents:      make(map[string]domain.EventData),
		deleteEvents:     make(map[string]domain.EventData),
		renameEvents:     make(map[string]domain.EventData),
		tempRenameEvents: make(map[string]struct{}),
	}

	daemonChans := daemonChans{
		// createChan: config.CreateChan,
		eventChan:  config.EventChan,
	}
	var senderWg sync.WaitGroup

	fsWatcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("failed to create fsWatcher : %w", err)
	}

	for _, eachPath := range config.AllFiles {
		fsWatcher.Add(eachPath.Path)
	}

	return &Watcher{
		Md:          watcherMd,
		daemonChans: daemonChans,
		ticker:      config.Ticker,
		senderWg:    &senderWg,
		filesMd:     filesMd,
		eventMaps:   eventMaps,
		logger:      config.Logger,
		fsWatcher:   fsWatcher,
	}, nil
}

func (w *Watcher) Start(wg *sync.WaitGroup) {
	defer wg.Done()
	defer w.fsWatcher.Close()

	w.logger.Infof("watcher has started for suite : %v", w.Md.rootName)

	w.senderWg.Add(1)
	go w.startSender(w.senderWg)
	// w.sendStartedWatchingResponse()

	for {
		select {
		case <-w.Md.ctx.Done():
			w.logger.Infof("shutting down the watcher for suite : %v", w.Md.rootName)

			w.senderWg.Wait()

			w.fsWatcher.Close()
			return
		case event := <-w.fsWatcher.Events:
			fmt.Println(event)
			switch {
			case event.Op.Has(fsnotify.Create):
				w.handleCreate(event.Name)
			case event.Op.Has(fsnotify.Write):
				w.handleWrite(event.Name)
			case event.Op.Has(fsnotify.Remove):
				w.handleDelete(event.Name)
			case event.Op.Has(fsnotify.Rename):
				w.fsWatcher.Add(event.Name)
				w.handleRename(event.Name)
			}
		}
	}
}

// not gonna use this
// the main Err that is returned is ErrEventOverflow
// and I dont think we need to handle it because the watcher wont generate that many events for the chan to overflow

// func (w *Watcher) WatchErrChan(wg *sync.WaitGroup) {
// 	w.logger.Infof("starting the watcher err chan for suite : %v", w.Md.rootName)
// 	defer wg.Done()
// 	for {
// 		select {
// 		case <-w.Md.ctx.Done():
// 			w.logger.Infof("shutting down the watcher err chan of path : %v", w.Md.rootName)
// 			return
// 		case err := <-w.fsWatcher.Errors:
// 			if err != nil {
// 				if errors.Is(err, fsnotify.ErrEventOverflow) {
// 					// todo : send the error to the manager and flush all the events and restart the watcher
// 					continue
// 				}
// 				w.logger.Errorf("error from fsnotify : %v", err)
// 			}
// 		}
// 	}
// }

func (w *Watcher) startSender(wg *sync.WaitGroup) {

	w.logger.Infof("starting the sender for suite : %v", w.Md.rootName)

	defer wg.Done()
	for {
		select {
		case <-w.ticker.C:
			parsedEvents := w.parseEvents()
			w.sendDataToManager(parsedEvents)
			w.makeNewEventMaps()
		case <-w.Md.ctx.Done():
			w.logger.Infof("shutting down the sender for suite : %v", w.Md.rootName)

			w.logger.Infof("flushing the events for suite : %v", w.Md.rootName)

			parsedEvents := w.parseEvents()
			w.sendDataToManager(parsedEvents)

			w.logger.Infof("the sender for suite %v has stopped", w.Md.rootName)
			return
		}
	}
}

// func (w *Watcher) sendStartedWatchingResponse() {

// 	w.daemonChans.createChan <- domain.WatcherResp{
// 		Response: fmt.Sprintf("diablo has started watching %v", w.Md.rootName),
// 		Err:      nil,
// 	}

// 	w.logger.Infof("watcher for suite %w sent response to the manager", w.Md.rootName)
// }

func (w *Watcher) handleCreate(path string) {

	if len(w.eventMaps.tempRenameEvents) > 0 {
		var oldPath string

		for path := range w.eventMaps.tempRenameEvents {
			oldPath = path
		}

		w.eventMaps.renameEvents[oldPath] = domain.EventData{
			Path:      oldPath,
			Name:      domain.Renamed,
			RootName:  w.Md.rootName,
			RenamedTo: path,
		}

		oldPathMd := w.filesMd[oldPath]

		if oldPathMd.Type == "dir" {
			delete(w.eventMaps.tempRenameEvents, path)
		}

		delete(w.filesMd, oldPath)
		w.filesMd[path] = domain.FilesMd{
			Name: getFileName(path),
			Path: path,
			Type: oldPathMd.Type,
		}

		w.fsWatcher.Add(path)
		return
	}

	w.eventMaps.createEvents[path] = domain.EventData{
		Path:     path,
		Name:     domain.Created,
		RootName: w.Md.rootName,
	}

	w.fsWatcher.Add(path)
}

func getFileName(path string) string {
	splitedPaths := strings.Split(path, `\`)
	return splitedPaths[len(splitedPaths)-1]
}

func (w *Watcher) handleWrite(path string) {
	w.eventMaps.writeEvents[path] = domain.EventData{
		Path:     path,
		Name:     domain.Written,
		RootName: w.Md.rootName,
	}
}
func (w *Watcher) handleDelete(path string) {
	w.eventMaps.deleteEvents[path] = domain.EventData{
		Path:     path,
		Name:     domain.Deleted,
		RootName: w.Md.rootName,
	}

	delete(w.filesMd, path)

	w.fsWatcher.Remove(path)
}

func (w *Watcher) handleRename(path string) {

	if _, ok := w.eventMaps.tempRenameEvents[path]; ok {
		delete(w.eventMaps.tempRenameEvents, path)
		return
	}

	w.eventMaps.tempRenameEvents[path] = struct{}{}

	w.fsWatcher.Remove(path)
}

// func (w *Watcher) parseEventsAndSendToDaemon() {
// 	parsedEvents := parseEvents(w.eventMaps)
// 	if len(parsedEvents) > 0 {
// 		w.daemonChans.eventChan <- parsedEvents
// 	}
// }

func (w *Watcher) parseEvents() []domain.EventData {
	for path := range w.eventMaps.deleteEvents {

		delete(w.eventMaps.writeEvents, path)
		_, ok := w.eventMaps.createEvents[path]
		if ok {
			delete(w.eventMaps.createEvents, path)
			delete(w.eventMaps.deleteEvents, path)
		}
	}

	var AllEvents []domain.EventData

	for _, event := range w.eventMaps.createEvents {
		AllEvents = append(AllEvents, event)
	}
	for _, event := range w.eventMaps.writeEvents {
		AllEvents = append(AllEvents, event)
	}
	for _, event := range w.eventMaps.deleteEvents {
		AllEvents = append(AllEvents, event)
	}
	for _, event := range w.eventMaps.renameEvents {
		AllEvents = append(AllEvents, event)
	}

	return AllEvents
}

func (w *Watcher) sendDataToManager(allData []domain.EventData) {
	if len(allData) > 0 {
		w.daemonChans.eventChan <- allData
	}
}

func (w *Watcher) makeNewEventMaps() {
	w.eventMaps.createEvents = make(map[string]domain.EventData)
	w.eventMaps.writeEvents = make(map[string]domain.EventData)
	w.eventMaps.deleteEvents = make(map[string]domain.EventData)
	w.eventMaps.renameEvents = make(map[string]domain.EventData)
}

// func parseEvents(eventMaps eventMaps) []domain.EventData {

// 	for path := range eventMaps.deleteEvents {

// 		delete(eventMaps.writeEvents, path)
// 		_, ok := eventMaps.createEvents[path]
// 		if ok {
// 			delete(eventMaps.createEvents, path)
// 			delete(eventMaps.deleteEvents, path)
// 		}
// 	}

// 	var AllEvents []domain.EventData

// 	for _, event := range eventMaps.createEvents {
// 		AllEvents = append(AllEvents, event)
// 	}
// 	for _, event := range eventMaps.writeEvents {
// 		AllEvents = append(AllEvents, event)
// 	}
// 	for _, event := range eventMaps.deleteEvents {
// 		AllEvents = append(AllEvents, event)
// 	}
// 	for _, event := range eventMaps.renameEvents {
// 		AllEvents = append(AllEvents, event)
// 	}

// 	return AllEvents
// }
