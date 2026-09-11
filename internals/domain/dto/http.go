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
	Name    string  `json:"name"`
	Files   []Event `json:"files"`
	Message string  `json:"message"`
}

type NewSuiteReq struct {
	Suites []Suite `json:"suites"`
}

// func ToNew

type Event struct {
	SuiteName string `json:"suiteName"`
	Path      string `json:"path"`
	Contents  []byte `json:"contents"`
	Event     string `json:"event"`
	FileType  string `json:"fileType"`
	Sha       string `json:"sha"`
	RenamedTo string `json:"renamedTo"`
}

func ToEvent(data domain.EventData) Event {
	return Event{
		SuiteName: data.RootName,
		Path:      data.Path,
		Event:     data.Name.String(),
		Contents:  data.Data,
		FileType:  data.FileType,
		RenamedTo: data.RenamedTo,
		Sha:       data.Sha,
	}
}

func ToDomainEvents(data []Event) []domain.EventData {
	var events []domain.EventData

	for _, each := range data {
		events = append(events, domain.EventData{
			RootName:  each.SuiteName,
			Path:      each.Path,
			Data:      each.Contents,
			Name:      domain.Event(each.Event),
			FileType:  each.FileType,
			Sha:       each.Sha,
			RenamedTo: each.RenamedTo,
		})
	}
	return events
}

func ToDomainEventAndCreatedEvent(data Event) domain.EventData {
	return domain.EventData{
		RootName: data.SuiteName,
		Path:     data.Path,
		Data:     data.Contents,
		FileType: data.FileType,
		Name:     domain.Created,
	}
}

type EventReq struct {
	Events []Event `json:"events"`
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

type ClientRegisterResp struct {
	Id string `json:"id"`
}

type GetUpdatesResp struct {
	Events  []Event `json:"events"`
}

type ClientSuiteUnwatchReq struct {
	ClientId string `json:"clientId"`
	SuiteName string `json:"suiteName"`
}

type SyncedReq struct {
	ClientId string `json:"clientId"`
}