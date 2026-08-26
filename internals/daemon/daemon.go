package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
	"github.com/sakamoto-max/diablod/internals/store"
	"github.com/sakamoto-max/diablod/internals/watcher"
)

type Daemon struct {
	WatchersChan  chan []domain.EventData
	HttpChan      chan dto.Http
	ShutdownCtx   context.Context
	senderWg      *sync.WaitGroup
	WatcherTicker *time.Ticker
	Changes       map[string]struct{}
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
		Changes:       make(map[string]struct{}),
		WatchersData:  make(map[string]domain.WatcherData),
		WorkersChan:   workersChan,
	}
}

func (d *Daemon) Start(wg *sync.WaitGroup) {

	defer wg.Done()
	log.Println("daemon has started")

	resp, err := d.PingLambda()
	if err != nil {
		log.Fatal(fmt.Errorf("failed to ping the daemon : %w", err))
	}

	log.Println("pinged the lambda")

	err = d.UpdateTheSuites(resp)
	if err != nil {
		log.Fatal(fmt.Errorf("failed to update the suites : %w", err))
	}

	log.Println("file updation completed")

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

				log.Printf("received watch request from : %v", input.Path)

				watching := d.checkIfAlreadyWatching(input.Path)
				if watching {
					log.Printf("diablod is already watching : %v", input.Path)
					d.HttpChan <- dto.Http{Response: "already watching"}
					continue
				}
				d.startNewWatcher(input.Path)
			case "unwatch":

				log.Printf("received unwatch request from : %v", input.Path)

				switch d.checkIfAlreadyWatching(input.Path) {
				case true:
					d.stopWatcher(input.Path)
					store.RemoveFromFilesWatching(input.Path)
					d.HttpChan <- dto.Http{Response: "diablod has stopped watching "}
				case false:
					d.HttpChan <- dto.Http{Response: "not watching"}
				}
			case "target":

				path := store.GetPath(input.Id)
				store.AddTarget(path, input.Path)

				d.HttpChan <- dto.Http{
					Response: fmt.Sprintf("%v has been set as target for %v", input.Path, path),
				}
			case "id":
				id, err := store.GetId(input.Path)
				if err != nil {
					d.HttpChan <- dto.Http{Response: err.Error()}
					continue
				}

				d.HttpChan <- dto.Http{Response: id}
			case "sync":
				err := d.Sync(input.SuiteName, input.Path)
				if err != nil {
					d.HttpChan <- dto.Http{Response: err.Error()}
					continue
				}
				d.HttpChan <- dto.Http{Response: "synced"}
			}
		}
	}
}

func (d *Daemon) PingLambda() ([]dto.Event, error) {
	client := http.Client{}

	ip := getIpAddress()

	data := dto.AliveReq{
		Ip: ip,
	}

	jsonData, _ := json.Marshal(data)

	req, err := http.NewRequest("POST", "http://localhost:3334/ping", bytes.NewBuffer(jsonData))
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
}

func (d *Daemon) checkIfAlreadyWatching(dir string) bool {
	if slices.Contains(store.FilesWatching, dir) {
		return true
	}

	return false
}

func (d *Daemon) stopWatcher(dir string) {
	data := d.WatchersData[dir]
	data.Cancel()
	data.Wg.Wait()
	delete(d.WatchersData, dir)
}

func (d *Daemon) stopAllWatchers() {
	for _, data := range d.WatchersData {
		data.Cancel()
		data.Wg.Wait()
	}
}

func (d *Daemon) startNewWatcher(dir string) {
	responseChan := make(chan string, 1)

	var wg sync.WaitGroup

	ctx, cancel := context.WithCancel(context.Background())

	d.WatchersData[dir] = domain.WatcherData{
		Cancel: cancel,
		Wg:     &wg,
	}

	id := store.AddToFilesWatching(dir)

	allPaths, pathsOfTypeFile := WalkDir(dir)

	rootName := allPaths[0].Name

	watcherConfig := watcher.WatcherConfig{
		CreateChan: responseChan,
		AllFiles:   allPaths,
		EventChan:  d.WatchersChan,
		Ticker:     d.WatcherTicker,
	}

	wg.Add(1)

	go watcher.New(ctx, watcherConfig).Start(&wg)

	d.WorkersChan <- domain.EventData{
		RootName:  rootName,
		Name:      domain.NewSuite,
		FilesData: pathsOfTypeFile,
	}

	watcherResp := <-responseChan

	d.HttpChan <- dto.Http{Response: watcherResp, Id: id}

	close(responseChan)
}

func (d *Daemon) restartWatchers() {
	if len(store.FilesWatching) > 0 {
		for _, path := range store.FilesWatching {
			ctx, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup

			allPaths, _ := WalkDir(path)

			d.WatchersData[path] = domain.WatcherData{
				Cancel: cancel,
				Wg:     &wg,
			}

			wg.Add(1)

			watcherConfig := watcher.WatcherConfig{
				CreateChan: nil,
				AllFiles:   allPaths,
				EventChan:  d.WatchersChan,
				Ticker:     d.WatcherTicker,
			}

			go watcher.New(ctx, watcherConfig).Start(&wg)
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
func WalkDir(path string) ([]domain.FilesMd, []domain.FilesMd) {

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

	return allFiles, onlyFileTypes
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
		if eachFile.FileType == "file" {
			err := makeFile(dirPath, eachFile.Path)
			if err != nil {
				return err
			}
			err = writeToFile(dirPath, eachFile.Path, eachFile.Contents)
			if err != nil {
				return err
			}
		}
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
