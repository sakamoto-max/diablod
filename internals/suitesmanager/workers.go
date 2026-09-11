package suitesmanager

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
	"github.com/sakamoto-max/diablod/internals/logger"
	"github.com/sakamoto-max/diablod/internals/store"
)

type Worker struct {
	id          int
	managerChan <-chan domain.EventData
	store       *store.Store
	logger      *logger.Logger
}

func MakeWorkers(numberOfWorkers int, managerChan <-chan domain.EventData, store *store.Store, logger *logger.Logger) []Worker {
	var workers []Worker

	for i := 0; i < numberOfWorkers; i++ {
		workers = append(workers, Worker{
			id:          i,
			managerChan: managerChan,
			store:       store,
			logger:      logger,
		})
	}

	return workers
}

func (w *Worker) Start(wg *sync.WaitGroup, parentPath string) {
	defer wg.Done()
	for {
		data, ok := <-w.managerChan
		if !ok {
			return
		}
		w.logger.Infof("SM worker %v got task for suite %v for event type : %v", w.id, data.RootName, data.Name)
		
		if parentPath == "" {
			parentPath = w.store.GetParentPath(data.RootName)
		}
		
		
		switch data.Name {
		case domain.Renamed:
			err := renameFile(parentPath, data.Path, data.RenamedTo)
			if err != nil {
				// todo : handle error
			}
		case domain.Deleted:
			err := deleteFile(parentPath, data.Path)
			if err != nil {
				// todo : handle error
			}
		case domain.Written:
			err := writeToFile(parentPath, data.Path, data.Data)
			if err != nil {
				// todo : handle error
			}
			
			w.store.AddNewSha(data.Path, data.Sha)
		case domain.Created:
			switch data.FileType {
			case "file":
				err := makeFile(parentPath, data.Path)
				if err != nil {
					// todo : handle error
				}
				if len(data.Data) > 0 {
					err := writeToFile(parentPath, data.Path, data.Data)
					if err != nil {
						// todo : handle error
					}
				}
			case "dir":
				err := makeDir(parentPath, data.Path)
				if err != nil {
					// todo : handle error
				}
			}
			w.logger.Infof("SM worker %v completed task for suite %v for event type : %v", w.id, data.RootName, data.Name)
		}
	}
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
	err := os.WriteFile(path, decompress(contents), os.ModePerm)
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

func decompress(data []byte) []byte {

	reader, _ := gzip.NewReader(bytes.NewReader(data))
	defer reader.Close()

	decompressedData, _ := io.ReadAll(reader)

	return decompressedData
}
