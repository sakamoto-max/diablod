package workers

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/logger"
	"github.com/sakamoto-max/diablod/internals/store"
)

type Worker struct {
	id         int
	daemonChan <-chan domain.EventData
	syncChan   chan domain.EventData
	store      *store.Store
	logger     *logger.Logger
}

func MakeWorkers(numberOfWorkers int, daemonChan chan domain.EventData, syncChan chan domain.EventData, store *store.Store, logger *logger.Logger) []*Worker {

	logger.Infof("making %v workers", numberOfWorkers)

	var workers []*Worker

	for i := 0; i < numberOfWorkers; i++ {
		worker := Worker{
			id:         i,
			daemonChan: daemonChan,
			syncChan:   syncChan,
			store:      store,
			logger:     logger,
		}

		workers = append(workers, &worker)
	}

	return workers
}

func (w *Worker) Start(wg *sync.WaitGroup) {
	defer wg.Done()

	w.logger.Infof("worker %v has started", w.id)

	for {
		event, ok := <-w.daemonChan
		if !ok {
			return
		}
		switch event.Name {
		case domain.NewSuite:

			switch event.FileType {
			case "file":
				contents := getFileContents(event.Path)

				sha := calculateSha(contents)
				w.store.AddNewSha(event.Path, sha)

				event.Data = compress(contents)
				event.Sha = sha

			case "dir":
				empty := IsAnEmptyDir(event.Path)
				if !empty {
					continue
				}
			}
		case domain.Created:
			fileType := GetFileType(event.Path)
			event.FileType = fileType
		case domain.Deleted:
		case domain.Renamed:
			event.RenamedTo = cleanPath(event.RenamedTo, event.RootName)
		case domain.Written:

			oldSha := w.store.GetSha(event.Path)

			contents := getFileContents(event.Path)

			newSha := calculateSha(contents)
			if oldSha == newSha {
				continue
			}
			w.store.AddNewSha(event.Path, newSha)

			event.Data = compress(contents)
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

func IsAnEmptyDir(path string) bool {

	file, _ := os.Open(path)

	_, err := file.Readdirnames(1)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return true
		}
	}

	return false
}

func getFileContents(path string) []byte {
	data, _ := os.ReadFile(path)
	return data
}

func cleanPath(path string, rootName string) string {

	splitedPaths := strings.Split(path, `\`)

	rootIndex := slices.Index(splitedPaths, rootName)

	return strings.Join(splitedPaths[rootIndex:], `\`)
}

func GetFileType(path string) string {
	file, _ := os.Stat(path)

	if file.IsDir() {
		return "dir"
	}

	return "file"
}

func compress(data []byte) []byte {
	var buf bytes.Buffer

	gz := gzip.NewWriter(&buf)

	_, err := gz.Write(data)
	if err != nil {
		panic(err)
	}

	err = gz.Close()
	if err != nil {
		panic(err)
	}

	return buf.Bytes()
}
