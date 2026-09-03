package store

import (
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/google/uuid"
)

var PathWithIds map[string]string
var ParentPaths map[string]string
var PathAndSha map[string]string

// need one with wathcer's id and

var (
	ErrNotFound = fmt.Errorf("not found")
)

func Init() {

	PathWithIds = make(map[string]string)
	ParentPaths = make(map[string]string)
	PathAndSha = make(map[string]string)

	pathsInBytes, err := os.ReadFile("../../files_watching.txt")
	// pathsInBytes, err := os.ReadFile("files_watching.txt")
	if err != nil {
		log.Fatal(fmt.Errorf("failed to read files watching list : %w", err))
	}

	p := strings.Split(string(pathsInBytes), "]]")

	if p[0] == "" {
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

		PathWithIds[path] = id
	}

}

func AddNewFileToWatching(path string) string {
	id := uuid.NewString()
	PathWithIds[path] = id

	return id
}

func RemoveFromFilesWatching(path string) {
	delete(PathWithIds, path)
}

func GetPath(Id string) string {

	for path, id := range PathWithIds {
		if id == Id {
			return path
		}
	}

	return ""
}

func GetId(path string) string {
	return PathWithIds[path]
}

func GetFilesWatching() []string {

	var paths []string

	for path := range PathWithIds {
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

func GetParentPath(suiteName string) string {
	return ParentPaths[suiteName]
}

func AddNewSha(path string, sha string) {
	PathAndSha[path] = sha
}

func GetSha(path string) string {
	return PathAndSha[path]
}

func UpdateSha(path string, sha string) {
	PathAndSha[path] = sha
}
