package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
	"github.com/sakamoto-max/diablod/internals/store"
	"github.com/sakamoto-max/diablod/internals/watcher"
)

var (
	ErrAlrWatching = errors.New("already watching")
	ErrNotWatching = errors.New("not watching")
)

type Daemon struct {
	WatchersChan  chan []domain.EventData
	HttpChan      chan dto.Http
	ShutdownCtx   context.Context
	senderWg      *sync.WaitGroup
	WatcherTicker *time.Ticker
	WorkersChan   chan<- domain.EventData
	WatchersData  map[string]domain.WatcherData
}

func New(ctx context.Context, HttpChan chan dto.Http, workersChan chan<- domain.EventData, watcherTicker *time.Ticker) *Daemon {

	var wg sync.WaitGroup
	watchersChan := make(chan []domain.EventData, 100)

	return &Daemon{
		HttpChan:      HttpChan,
		WatchersChan:  watchersChan,
		senderWg:      &wg,
		ShutdownCtx:   ctx,
		WatcherTicker: watcherTicker,
		WatchersData:  make(map[string]domain.WatcherData),
		WorkersChan:   workersChan,
	}
}

func (d *Daemon) Start(wg *sync.WaitGroup) {

	defer wg.Done()
	log.Println("daemon has started")

	go d.GetUpdatesFromLambdaAndSynchronize()

	d.senderWg.Add(1)
	go d.WatchWatchers(d.senderWg)

	go d.restartWatchers()

	for {
		select {
		case <-d.ShutdownCtx.Done():
			d.stop()
			return
		case input := <-d.HttpChan:

			switch input.Operation {
			case "watch":

				watcherResp, err := d.startNewWatcher(input.Path)
				if err != nil {
					d.HttpChan <- dto.Http{Response: err.Error()}
					continue
				}

				d.HttpChan <- dto.Http{Response: watcherResp.Response}
			case "unwatch":

				response, err := d.Unwatch(input.Path)
				if err != nil {
					d.HttpChan <- dto.Http{Response: err.Error()}
					continue
				}
				d.HttpChan <- dto.Http{Response: response}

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

			}
		}
	}
}

func (d *Daemon) GetUpdatesFromLambdaAndSynchronize() {
	resp, err := d.SendAliveReqToLambda()
	if err != nil {
		log.Printf("failed to ping the lambda : %v", err)
		return
	}

	err = d.UpdateTheSuites(resp)
	if err != nil {
		// todo : needs to retry
		log.Println(fmt.Errorf("failed to update the suites : %w", err))
	}
}

func (d *Daemon) Unwatch(path string) (string, error) {

	watching := d.checkIfAlreadyWatching(path)
	if watching {
		d.stopWatcher(path)
		store.RemoveFromFilesWatching(path)
		return "diablo has stopped watching " + path, nil
	}

	return "", ErrNotWatching

}

func (d *Daemon) SendAliveReqToLambda() ([]dto.Event, error) {
	client := http.Client{}

	ip := getIpAddress()

	data := dto.AliveReq{
		Ip: ip,
	}

	jsonData, _ := json.Marshal(data)

	req, err := http.NewRequest("POST", "http://localhost:3334/alive", bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, fmt.Errorf("failed to create a new request : %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send the request :%w", err)
	}

	if resp.Status != "200 OK" {
		return nil, fmt.Errorf("error occured in pinging the daemon : %w", err)
	}

	var response []dto.Event
	json.NewDecoder(resp.Body).Decode(&response)

	return response, err
}

func (d *Daemon) UpdateTheSuites(events []dto.Event) error {
	for _, event := range events {
		parentPath := store.GetParentPath(event.SuiteName)
		err := updateSuite(event, parentPath)
		if err != nil {
			return err
		}
	}

	return nil
}

func updateSuite(event dto.Event, parentPath string) error {

	switch event.Event {
	case "create":
		err := makeFile(parentPath, event.Path)
		if err != nil {
			return err
		}
	case "rename":
		err := renameFile(parentPath, event.Path, event.RenamedTo)
		if err != nil {
			return err
		}

	case "delete":
		err := deleteFile(parentPath, event.Path)
		if err != nil {
			return err
		}
	case "written":

		err := writeToFile(parentPath, event.Path, event.Contents)
		if err != nil {
			return err
		}
	}

	return nil
}

func (d *Daemon) WatchWatchers(wg *sync.WaitGroup) {
	defer wg.Done()

	log.Println("started watching watchers")

	for {
		select {
		case <-d.ShutdownCtx.Done():
			log.Println("shutting down the watchers")
			return
		case data := <-d.WatchersChan:
			fmt.Println("data received from watchers")

			for _, event := range data {
				d.WorkersChan <- event
			}
			fmt.Println("data sent to workers")
		}
	}
}

func (d *Daemon) stop() {
	log.Println("shutting down daemon")
	d.stopAllWatchers()
	d.WatcherTicker.Stop()
	log.Println("all watchers have stopped")
	close(d.WatchersChan)
	d.sendDataToWorkers()
	log.Println("data sent to workers")
}

func (d *Daemon) stopAllWatchers() {
	for _, data := range d.WatchersData {
		data.Cancel()
		data.Wg.Wait()
	}
}

func (d *Daemon) sendDataToWorkers() {

	for {
		events, ok := <-d.WatchersChan
		if !ok {
			return
		}
		for _, event := range events {
			d.WorkersChan <- event
		}

	}
}

func (d *Daemon) checkIfAlreadyWatching(path string) bool {
	_, ok := store.PathWithIds[path]
	if !ok {
		return false
	}

	return true
}

func (d *Daemon) stopWatcher(dir string) {
	data := d.WatchersData[dir]
	data.Cancel()
	data.Wg.Wait()
	delete(d.WatchersData, dir)
}

func (d *Daemon) startNewWatcher(path string) (domain.WatcherResp, error) {

	watching := d.checkIfAlreadyWatching(path)
	if watching {
		return domain.WatcherResp{}, ErrAlrWatching
	}

	responseChan := make(chan domain.WatcherResp, 1)

	var wg sync.WaitGroup

	ctx, cancel := context.WithCancel(context.Background())

	id := store.AddNewFileToWatching(path)

	d.WatchersData[id] = domain.WatcherData{
		Cancel: cancel,
		Wg:     &wg,
	}

	allFilePaths, pathsOfTypeFile, pathsOfTypeDir := WalkDir(path)

	rootName := allFilePaths[0].Name

	watcherConfig := watcher.WatcherConfig{
		Id:         id,
		CreateChan: responseChan,
		AllFiles:   allFilePaths,
		EventChan:  d.WatchersChan,
		Ticker:     d.WatcherTicker,
	}

	wg.Add(1)

	go watcher.New(ctx, watcherConfig).Start(&wg)

	for _, eachPath := range pathsOfTypeFile {
		d.WorkersChan <- domain.EventData{
			RootName: rootName,
			Name:     domain.NewSuite,
			Path:     eachPath.Path,
			FileType: eachPath.Type,
		}
	}

	for _, eachPath := range pathsOfTypeDir {
		d.WorkersChan <- domain.EventData{
			RootName: rootName,
			Name:     domain.NewSuite,
			Path:     eachPath.Path,
			FileType: eachPath.Type,
		}
	}

	watcherResp := <-responseChan

	close(responseChan)

	if watcherResp.Err != nil {
		return domain.WatcherResp{}, watcherResp.Err
	}

	return watcherResp, nil
}

func (d *Daemon) restartWatchers() {
	if len(store.PathWithIds) > 0 {
		for path, id := range store.PathWithIds {

			ctx, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup

			d.WatchersData[id] = domain.WatcherData{
				Cancel: cancel,
				Wg:     &wg,
			}

			allPaths, _, _ := WalkDir(path)

			responseChan := make(chan domain.WatcherResp, 1)

			watcherConfig := watcher.WatcherConfig{
				Id:         id,
				CreateChan: responseChan,
				AllFiles:   allPaths,
				EventChan:  d.WatchersChan,
				Ticker:     d.WatcherTicker,
			}

			wg.Add(1)
			go watcher.New(ctx, watcherConfig).Start(&wg)

			watcherResp := <-responseChan
			close(responseChan)

			if watcherResp.Err != nil {
				log.Println(watcherResp.Err.Error())
				continue
			}

			log.Println(watcherResp.Response)
		}
	}
}

func (d *Daemon) Sync(suiteName string, path string) error {
	data, err := GetSuiteData(suiteName)
	if err != nil {
		return err
	}

	err = CreateSuite(data, path)
	if err != nil {
		return err
	}
	return nil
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

func GetSuiteData(suiteName string) (*dto.SyncResp, error) {
	client := http.Client{}

	ip := getIpAddress()

	reqData := dto.SyncReq{
		SuiteName: suiteName,
		Ip:        ip,
	}

	jsonData, _ := json.Marshal(reqData)

	req, err := http.NewRequest("GET", "http://localhost:3334/suite", bytes.NewBuffer(jsonData))
	if err != nil {
		fmt.Println(err)
		return nil, fmt.Errorf("failed to create a new request : %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		fmt.Println(err)
		return nil, fmt.Errorf("failed to send the request : %w", err)
	}

	defer resp.Body.Close()

	var response dto.SyncResp

	json.NewDecoder(resp.Body).Decode(&response)
	return &response, nil

}

func CreateSuite(data *dto.SyncResp, dirPath string) error {
	for _, eachFile := range data.Files {
		switch eachFile.FileType {
		case "file":
			err := makeFile(dirPath, eachFile.Path)
			if err != nil {
				return err
			}
			err = writeToFile(dirPath, eachFile.Path, eachFile.Contents)
			if err != nil {
				return err
			}
		case "dir":
			err := makeDir(dirPath, eachFile.Path)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func makeDir(dirPath string, path string) error {
	path = filepath.Join(dirPath, path)

	err := os.Mkdir(path, os.ModePerm)
	if err != nil {
		return fmt.Errorf("failed to create file %v : %w", path, err)
	}

	return nil
}

func makeFile(dirPath string, path string) error {
	parentPath, fileName := getParentAndFileName(path)

	// make parent
	parentPath = filepath.Join(dirPath, parentPath)
	err := os.MkdirAll(parentPath, os.ModePerm)
	if err != nil {
		return fmt.Errorf("failed to create file %v : %w", path, err)
	}

	// make child
	filePath := filepath.Join(parentPath, fileName)
	osFile, err := os.OpenFile(filePath, os.O_CREATE, os.ModePerm)
	if err != nil {
		return fmt.Errorf("failed to create file %v : %w", path, err)
	}

	osFile.Close()

	return nil
}

func writeToFile(dirPath string, path string, contents []byte) error {
	path = filepath.Join(dirPath, path)
	err := os.WriteFile(path, contents, os.ModePerm)
	if err != nil {
		return fmt.Errorf("failed to write to file %v : %w", path, err)
	}

	return nil
}

func renameFile(parentPath string, oldPath string, renamedTo string) error {
	err := os.Rename(filepath.Join(parentPath, oldPath), filepath.Join(parentPath, renamedTo))
	if err != nil {
		return fmt.Errorf("failed to rename file %v : %w", oldPath, err)
	}
	return nil
}

func deleteFile(parentPath string, path string) error {
	err := os.Remove(filepath.Join(parentPath, path))
	if err != nil {
		return fmt.Errorf("failed to delete file %v : %w", path, err)
	}
	return nil
}

func getParentAndFileName(path string) (string, string) {
	allFiles := strings.Split(path, `\`)

	parentPath := strings.Join(allFiles[:len(allFiles)-1], `\`)
	fileName := allFiles[len(allFiles)-1]

	return parentPath, fileName
}

func getIpAddress() string {
	conn, err := net.Dial("udp", "8.8.8.8:80")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	localAddr := conn.LocalAddr().(*net.UDPAddr)

	return localAddr.IP.String()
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
