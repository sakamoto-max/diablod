package store

import (
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/google/uuid"
)

var FilesWatching []string
var SyncFilesTarget map[string]string
var PathWithIds map[string]string
var Targets map[string]string
var IdPaths map[string]string
var ParentPaths map[string]string

var (
	ErrNotFound = fmt.Errorf("not found")
)

func init() {

	FilesWatching = []string{}
	PathWithIds = make(map[string]string)
	Targets = make(map[string]string)
	SyncFilesTarget = make(map[string]string)
	IdPaths = make(map[string]string)
	ParentPaths = make(map[string]string)

	pathsInBytes, err := os.ReadFile("../../files_watching.txt")
	if err != nil {
		log.Fatal(fmt.Errorf("failed to read files watching list : %w", err))
	}

	p := strings.Split(string(pathsInBytes), "]]")

	if p[0] == "" {
		FilesWatching = []string{}
		return
	}

	for _, v := range p {
		if v == "" {
			continue
		}

		data := strings.Split(v, "--")
		path := strings.TrimSpace(data[0])
		id := strings.TrimSpace(data[1])

		parentPath, suiteName := getParentPathAndSuiteName(path)
		ParentPaths[suiteName] = parentPath

		fmt.Println(path)
		fmt.Println(id)

		PathWithIds[id] = path
		IdPaths[path] = id
		FilesWatching = append(FilesWatching, path)
	}

}

func AddToFilesWatching(path string) string {
	FilesWatching = append(FilesWatching, path)
	id := uuid.NewString()
	PathWithIds[id] = path
	IdPaths[path] = id
	return id
}

func RemoveFromFilesWatching(path string) {
	var newPaths []string
	for _, v := range FilesWatching {
		if v == path {
			continue
		}
		newPaths = append(newPaths, v)
	}

	newPathsWithIds := make(map[string]string)
	for k, v := range PathWithIds {
		if v == path {
			continue
		}

		newPathsWithIds[k] = v
	}

	newIdPaths := make(map[string]string)

	for k, v := range IdPaths {
		if v == path {
			continue
		}
		newIdPaths[k] = v
	}

	FilesWatching = newPaths
	PathWithIds = newPathsWithIds
	IdPaths = newIdPaths
}

func GetPath(id string) string {
	return PathWithIds[id]
}

func AddTarget(path string, target string) {
	Targets[path] = target
}

func GetTarget(path string) string {
	return Targets[path]
}

func GetId(path string) (string, error) {
	id, ok := IdPaths[path]
	if !ok {
		return "", ErrNotFound
	}

	return id, nil

}

func getParentPathAndSuiteName(path string) (string, string) {
	allFiles := strings.Split(path, `\`)
	parentPath := strings.Join(allFiles[:len(allFiles)-1], `\`)
	suiteName := allFiles[len(allFiles)-1]

	return parentPath, suiteName
}

func GetParentPath(suiteName string) string {
	return ParentPaths[suiteName]
}
