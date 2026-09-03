package workers

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/store"
)

type Worker struct {
	id         int
	daemonChan <-chan domain.EventData
	syncChan   chan domain.EventData
}

func MakeWorkers(numberOfWorkers int, daemonChan chan domain.EventData, syncChan chan domain.EventData) []*Worker {

	var workers []*Worker

	for i := 0; i < numberOfWorkers; i++ {
		worker := Worker{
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
		event, ok := <-w.daemonChan
		if !ok {
			return
		}
		switch event.Name {
		case domain.NewSuite:

			switch event.FileType {
			case "file":
				contents, err := getFileContents(event.Path)
				if err != nil {
					// todo
				}

				sha := calculateSha(contents)
				store.AddNewSha(event.Path, sha)

				event.Data = contents
				event.Sha = sha

			case "dir":
				empty, err := IsAnEmptyDir(event.Path)
				if err != nil {
					// todo
				}
				if !empty {
					continue
				}
			}
		case domain.Created:
			fileType, err := GetFileType(event.Path)
			if err != nil {
				// todo
			}
			event.FileType = fileType
		case domain.Deleted:
		case domain.Renamed:
			event.RenamedTo = cleanPath(event.RenamedTo, event.RootName)
		case domain.Written:

			oldSha := store.GetSha(event.Path)

			contents, err := getFileContents(event.Path)
			if err != nil {
				// todo
			}
			newSha := calculateSha(contents)
			if oldSha == newSha {
				continue
			}
			store.UpdateSha(event.Path, newSha)

			event.Data = contents
			event.Sha = newSha
		}

		event.Path = CleanPath(event.Path, event.RootName)
		w.syncChan <- event
	}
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

func calculateSha(data []byte) string {

	hasher := sha256.New()

	checksum := hasher.Sum(data)

	checksumString := hex.EncodeToString(checksum)

	return checksumString
}

func IsAnEmptyDir(path string) (bool, error) {

	file, err := os.Open(path)
	if err != nil {
		return false, fmt.Errorf("failed to open the file %v : %w", path, err)
	}

	_, err = file.Readdirnames(1)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return true, nil
		}
	}

	return false, nil
}

func getFileContents(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to get the data : %w", err)
	}

	return data, nil
}

// func (w *Worker) GetData(path string) ([]byte, error) {
// 	dataInBytes, err := os.ReadFile(path)
// 	if err != nil {
// 		return nil, fmt.Errorf("failed to get the data : %w", err)
// 	}

// 	return dataInBytes, nil
// }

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

// func GetData(event domain.EventData) domain.EventData {

// 	for i := range event.FilesData {
// 		contents, err := os.ReadFile(event.FilesData[i].Path)
// 		if err != nil {
// 			fmt.Println(err)
// 			return domain.EventData{}
// 		}

// 		fileType, err := GetFileType(event.FilesData[i].Path)
// 		if err != nil {
// 			fmt.Println(err)
// 			return domain.EventData{}
// 		}

// 		event.FilesData[i].Type = fileType
// 		event.FilesData[i].Contents = contents
// 		event.FilesData[i].Path = CleanPath(event.FilesData[i].Path, event.RootName)
// 	}

// 	return event
// }
