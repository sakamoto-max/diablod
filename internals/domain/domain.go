package domain

import (
	"context"
	"sync"
	"time"
)

type FilesMd struct {
	Name     string
	Path     string
	Type     string
	Contents []byte
}

type WatchersManagerConfig struct {
	DeamonChan     chan WatcherOperation
	WatchersTicker *time.Ticker
}

type WatcherCreateData struct {
	CreateChan chan string
	EventChan  chan EventData
	AllFiles   []FilesMd
	Ticker     *time.Ticker
}

type WatcherData struct {
	Cancel context.CancelFunc
	Wg     *sync.WaitGroup
}

type WatcherJob struct {
	JobName string
	Path    string
}

// Event types

type Event string

func (e Event) String() string {
	return string(e)
}

var Sync Event = "sync"
var Update Event = "update"
var Created Event = "created"
var Deleted Event = "deleted"
var Renamed Event = "renamed"
var Written Event = "written"
var UpdateData Event = "update_data"
var NewSuite Event = "new_suite"

// Event data

type EventData struct {
	RootName  string
	Path      string
	Data      []byte
	Name      Event
	RenamedTo string
	FileType string
	Sha      string
}

type WatcherResp struct {
	Response string
	Err      error
}

type NewWatcherResp struct {
	Response string
	// Err      error
	Data []EventData
}

// type newSuiteDto struct {
// 	suiteName string
// 	FilesData []EventData
// }

// type newSuiteReq struct {
// 	suite []newSuiteDto
// }

type WatcherOperation struct {
	Operation       string
	Path            string
	WatcherResponse string
	Error           error
}
