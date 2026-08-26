package watcher

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/google/uuid"
	"github.com/sakamoto-max/diablod/internals/domain"
)

type WatcherConfig struct {
	CreateChan chan string
	AllFiles   []domain.FilesMd
	EventChan  chan []domain.EventData
	Ticker     *time.Ticker
}

type Watcher struct {
	Md          watcherMd
	eventMaps   eventMaps
	daemonChans daemonChans
	ticker      *time.Ticker
	senderWg    *sync.WaitGroup
	fsWatcher   *fsnotify.Watcher
	filesMd     map[string]domain.FilesMd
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
	createChan chan string
	eventChan  chan []domain.EventData
}

func New(ctx context.Context, config WatcherConfig) *Watcher {

	watcherMd := watcherMd{
		id:       uuid.New().String(),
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
		createChan: config.CreateChan,
		eventChan:  config.EventChan,
	}
	var senderWg sync.WaitGroup

	return &Watcher{
		Md:          watcherMd,
		daemonChans: daemonChans,
		ticker:      config.Ticker,
		senderWg:    &senderWg,
		filesMd:     filesMd,
		eventMaps:   eventMaps,
	}
}

func (w *Watcher) Start(wg *sync.WaitGroup) {
	defer wg.Done()

	fsWatcher, err := fsnotify.NewWatcher()
	if err != nil {
		var errorData []domain.EventData

		errorData = append(errorData, domain.EventData{
			Err: fmt.Errorf("failed to create fs watcher : %w", err),
		})

		w.daemonChans.eventChan <- errorData
		
		return
	}

	for _, eachPath := range w.filesMd {
		fsWatcher.Add(eachPath.Path)
	}

	fmt.Println("watcher has started")

	w.fsWatcher = fsWatcher
	w.senderWg.Add(1)
	go w.startSender(w.senderWg)
	w.sendStartedWatchingResponse()

	for {
		select {
		case <-w.Md.ctx.Done():
			w.senderWg.Wait()
			return
		case event := <-w.fsWatcher.Events:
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

func (w *Watcher) startSender(wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case <-w.ticker.C:

			parsedEvents := parseEvents(w.eventMaps)

			if len(parsedEvents) > 0 {

				w.daemonChans.eventChan <- parsedEvents

				w.eventMaps.createEvents = make(map[string]domain.EventData)
				w.eventMaps.writeEvents = make(map[string]domain.EventData)
				w.eventMaps.deleteEvents = make(map[string]domain.EventData)
				w.eventMaps.renameEvents = make(map[string]domain.EventData)
			}
		case <-w.Md.ctx.Done():
			return
		}
	}
}

func (w *Watcher) sendStartedWatchingResponse() {

	if w.daemonChans.createChan == nil {
		log.Printf("diablo has started watching %v", w.Md.rootName)
		return
	}

	w.daemonChans.createChan <- fmt.Sprintf("diablo has started watching %v", w.Md.rootName)
}

func parseEvents(eventMaps eventMaps) []domain.EventData {

	for path := range eventMaps.deleteEvents {

		delete(eventMaps.writeEvents, path)
		_, ok := eventMaps.createEvents[path]
		if ok {
			delete(eventMaps.createEvents, path)
			delete(eventMaps.deleteEvents, path)
		}
	}

	var AllEvents []domain.EventData

	for _, event := range eventMaps.createEvents {
		AllEvents = append(AllEvents, event)
	}
	for _, event := range eventMaps.writeEvents {
		AllEvents = append(AllEvents, event)
	}
	for _, event := range eventMaps.deleteEvents {
		AllEvents = append(AllEvents, event)
	}
	for _, event := range eventMaps.renameEvents {
		AllEvents = append(AllEvents, event)
	}

	return AllEvents
}

func (w *Watcher) handleCreate(path string) {

	if len(w.eventMaps.tempRenameEvents) > 0 {
		var oldPath string

		// change this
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

		return
	}

	w.eventMaps.createEvents[path] = domain.EventData{
		Path:     path,
		Name:     domain.Created,
		RootName: w.Md.rootName,
	}

	w.fsWatcher.Add(path)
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
}

func (w *Watcher) handleRename(path string) {

	if _, ok := w.eventMaps.tempRenameEvents[path]; ok {
		delete(w.eventMaps.tempRenameEvents, path)
		return
	}

	w.eventMaps.tempRenameEvents[path] = struct{}{}
}

func getFileName(path string) string {
	splitedPaths := strings.Split(path, `\`)
	return splitedPaths[len(splitedPaths)-1]
}
