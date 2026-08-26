package workers

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/sakamoto-max/diablod/internals/domain"
)


type Worker struct {
	Ctx        context.Context
	id         int
	daemonChan <-chan domain.EventData
	syncChan   chan domain.EventData
}

func MakeWorkers(ctx context.Context, numberOfWorkers int, daemonChan chan domain.EventData, syncChan chan domain.EventData) []*Worker {

	var workers []*Worker

	for i := 0; i < numberOfWorkers; i++ {
		worker := Worker{
			Ctx:        ctx,
			id:         i,
			daemonChan: daemonChan,
			syncChan:   syncChan,
		}

		workers = append(workers, &worker)
	}

	return workers
}

func (w *Worker) Start(wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		select {
		case <-w.Ctx.Done():
			return
		case event := <-w.daemonChan:

			fmt.Println("event received from daemon")

			switch event.Name {
			case domain.NewSuite:
				event = GetData(event)
				w.syncChan <- event

			case domain.Created:
				fileType, err := GetFileType(event.Path)
				if err != nil {
					// todo
				}
				event.FileType = fileType
				event.Path = cleanPath(event.Path, event.RootName)
				w.syncChan <- event
			case domain.Deleted:
				event.Path = cleanPath(event.Path, event.RootName)
				w.syncChan <- event
			case domain.Renamed:
				event.Path = cleanPath(event.Path, event.RootName)
				event.RenamedTo = cleanPath(event.RenamedTo, event.RootName)
				w.syncChan <- event
			case domain.Written:
				data, err := w.GetData(event.Path)
				if err != nil {
					// todo
				}
				event.Data = data
				event.Path = cleanPath(event.Path, event.RootName)
				w.syncChan <- event
				fmt.Println("data sent to synchronizer")
			}
		}
	}

}

func (w *Worker) GetData(path string) ([]byte, error) {
	dataInBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to get the data : %w", err)
	}

	return dataInBytes, nil
}

func cleanPath(path string, rootName string) string {

	splitedPaths := strings.Split(path, `\`)

	rootIndex := slices.Index(splitedPaths, rootName)

	return strings.Join(splitedPaths[rootIndex:], `\`)
}

func GetFileType(path string) (string, error) {
	file, err := os.Stat(path)
	if err != nil {
		return "", err
	}

	if file.IsDir() {
		return "dir", nil
	}

	return "file", nil

}

func GetData(event domain.EventData) domain.EventData {

	for i := range event.FilesData {
		contents, err := os.ReadFile(event.FilesData[i].Path)
		if err != nil {
			fmt.Println(err)
			return domain.EventData{}
		}

		fileType, err := GetFileType(event.FilesData[i].Path)
		if err != nil {
			fmt.Println(err)
			return domain.EventData{}
		}

		event.FilesData[i].Type = fileType
		event.FilesData[i].Contents = contents
		event.FilesData[i].Path = CleanPath(event.FilesData[i].Path, event.RootName)
	}

	return event
}

func CleanPath(path string, rootName string) string {
	paths := strings.Split(path, `\`)
	var rootIndex int
	for i := 0; i < len(paths); i++ {
		if paths[i] == rootName {
			rootIndex = i
		}
	}

	p := strings.Join(paths[rootIndex:], `\`)

	return p
}
