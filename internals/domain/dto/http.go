package dto

import "github.com/sakamoto-max/diablod/internals/domain"

type Http struct {
	Path      string `json:"path"`
	Operation string `json:"operation"`
	Response  string `json:"response"`
	Id        string `json:"id"`
	SuiteName string `json:"suiteName"`
	Status    StatusResp
}

type Suite struct {
	Name  string  `json:"name"`
	Files []Event `json:"files"`
}

type SuiteReq struct {
	Suites []Suite `json:"suites"`
}

type Event struct {
	SuiteName string `json:"suiteName"`
	Path      string `json:"path"`
	Event     string `json:"event"`
	Contents  []byte `json:"contents"`
	FileType  string `json:"fileType"`
	RenamedTo string `json:"renamedTo"`
}

type EventReq struct {
	Events []Event `json:"events"`
}

func ToNewSuiteReq(data domain.EventData) Suite {
	var files []Event

	for _, eachFile := range data.FilesData {
		files = append(files, Event{
			SuiteName: data.RootName,
			Path:      eachFile.Path,
			Event:     eachFile.Type,
			Contents:  eachFile.Contents,
			FileType:  eachFile.Type,
			RenamedTo: eachFile.Path,
		})
	}

	return Suite{
		Name:  data.RootName,
		Files: files,
	}
}

func ToEventReq(data domain.EventData) Event {
	return Event{
		SuiteName: data.RootName,
		Path:      data.Path,
		Event:     data.Name.String(),
		Contents:  data.Data,
		FileType:  data.FileType,
		RenamedTo: data.RenamedTo,
	}
}

type SyncReq struct {
	SuiteName string `json:"suiteName"`
	Ip        string `json:"ip"`
}

type SyncResp struct {
	SuiteName string  `json:"name"`
	Files     []Event `json:"files"`
}

type AliveReq struct {
	Ip string `json:"ip"`
}

type StatusResp struct {
	DeamonStatus      string   `json:"deamonStatus"`
	FilesWatching     []string `json:"filesWatching"`
	ConnectedToLambda string   `json:"connectedToLambda"`
}
