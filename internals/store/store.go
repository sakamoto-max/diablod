package store

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/sakamoto-max/diablod/internals/logger"
)

var (
	ErrNotFound = errors.New("not found")
)

var (
	mu sync.Mutex
)

type Store struct {
	pathWithIds map[string]string
	parentPaths map[string]string
	pathAndSha  map[string]string
	daemonId    string
	tkn         string
}

func New(logger *logger.Logger) (*Store, error) {

	logger.Info("creating store")

	PathWithIds := make(map[string]string)
	ParentPaths := make(map[string]string)
	PathAndSha := make(map[string]string)
	id := ""
	tkn := ""

	setupFile, err := os.ReadFile("../../setup.txt")
	if err != nil {
		return nil, fmt.Errorf("failed to read setup.txt : %w", err)
	}

	if len(setupFile) > 0 {
		id = strings.Split(string(setupFile), "--")[0]
		tkn = strings.Split(string(setupFile), "--")[1]
	}

	fmt.Println(len(setupFile))

	// daemonId := strings.Split(string(setupFile), "\n")[0
	// daemonId := strings.Split(string(setupFile), "--")[0]
	// tkn := strings.Split(string(setupFile), "--")[1]

	logger.Info("reading files_watching.txt")
	pathsInBytes, err := os.ReadFile("../../files_watching.txt")
	if err != nil {
		return nil, fmt.Errorf("failed to read files_watching.txt : %w", err)
	}

	allPaths := strings.Split(string(pathsInBytes), "]]")

	if len(allPaths) > 0 {
		for _, v := range allPaths {
			if v == "" {
				continue
			}

			data := strings.Split(v, "--")
			path := strings.TrimSpace(data[0])
			id := strings.TrimSpace(data[1])

			parentPath, suiteName := getParentPathAndSuiteName(path)
			ParentPaths[suiteName] = parentPath

			PathWithIds[path] = id
		}
	}

	logger.Info("completed reading files_watching.txt")

	logger.Info("reading sha.txt")

	shaDataInBytes, err := os.ReadFile("../../sha.txt")
	if err != nil {
		return nil, fmt.Errorf("failed to read sha list : %w", err)
	}

	allData := strings.Split(string(shaDataInBytes), "]]")

	if len(allData) > 0 {

		for _, v := range allData {
			if v == "" {
				continue
			}

			data := strings.Split(v, "--")
			path := strings.TrimSpace(data[0])
			sha := strings.TrimSpace(data[1])

			PathAndSha[path] = sha
		}
	}

	logger.Info("completed reading sha.txt")

	logger.Info("completed creating store")

	return &Store{
		pathWithIds: PathWithIds,
		parentPaths: ParentPaths,
		pathAndSha:  PathAndSha,
		daemonId:    id,
		tkn:         tkn,
	}, nil
}

func (s *Store) GetToken() string {
	return s.tkn
}

func (s *Store) SetToken(tkn string) {
	s.tkn = tkn
}

func (s *Store) AddNewFileToWatching(path string) string {
	id := uuid.NewString()
	s.pathWithIds[path] = id
	return id
}

func (s *Store) RemoveFromFilesWatching(path string) {
	delete(s.pathWithIds, path)
}

func (s *Store) AlreadyWatching(path string) bool {
	_, ok := s.pathWithIds[path]
	return ok
}

func (s *Store) GetSuiteName(wholePath string) string {
	for suiteName, path := range s.parentPaths {
		if wholePath == path {
			return suiteName
		}
	}
	return ""
}

func (s *Store) GetPath(Id string) string {

	for path, id := range s.pathWithIds {
		if id == Id {
			return path
		}
	}

	return ""
}

func (s *Store) GetAllFilesWatching() map[string]string {
	return s.pathWithIds
}

func (s *Store) GetAllShas() map[string]string {
	return s.pathAndSha
}

func (s *Store) GetWatcherId(path string) string {
	return s.pathWithIds[path]
}

func (s *Store) GetFilesWatching() []string {

	var paths []string

	for path := range s.pathWithIds {
		paths = append(paths, path)
	}

	return paths
}

func getParentPathAndSuiteName(path string) (string, string) {
	allFiles := strings.Split(path, `\`)
	parentPath := strings.Join(allFiles[:len(allFiles)-1], `\`)
	suiteName := allFiles[len(allFiles)-1]

	return parentPath, suiteName
}

func (s *Store) GetParentPath(suiteName string) string {
	return s.parentPaths[suiteName]
}

func (s *Store) AddNewParentPath(path string) {
	parentPath, suiteName := getParentPathAndSuiteName(path)
	s.parentPaths[suiteName] = parentPath
}

func (s *Store) AddNewSha(path string, sha string) {
	mu.Lock()
	s.pathAndSha[path] = sha
	mu.Unlock()
}

func (s *Store) GetSha(path string) string {
	return s.pathAndSha[path]
}

func (s *Store) GetDaemonId() string {
	return s.daemonId
}

func (s *Store) SetDaemonId(id string) {
	s.daemonId = id
}

// func (s *Store) UpdateSha(path string, sha string) {
// 	s.pathAndSha[path] = sha
// }
