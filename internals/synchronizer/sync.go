package synchronizer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
)

type Synchronizer struct {
	Ctx           context.Context
	httpClient    *http.Client
	WorkersChan   <-chan domain.EventData
	Ticker        *time.Ticker
	Events        []domain.EventData
	NewSuiteEvent []domain.EventData
}

func New(ctx context.Context, workersChan <-chan domain.EventData, ticker *time.Ticker) *Synchronizer {

	httpClient := http.Client{}

	return &Synchronizer{
		Ctx:           ctx,
		WorkersChan:   workersChan,
		Events:        make([]domain.EventData, 0),
		NewSuiteEvent: make([]domain.EventData, 0),
		httpClient:    &httpClient,
		Ticker:        ticker,
	}
}

func (s *Synchronizer) Start(wg *sync.WaitGroup) {
	defer wg.Done()

	log.Println("synchronizer has started")

	for {
		select {
		case <-s.Ctx.Done():
			s.sendReq()
			return

		case event := <-s.WorkersChan:

			if event.Name == domain.NewSuite {
				s.NewSuiteEvent = append(s.NewSuiteEvent, event)
				continue
			}

			s.Events = append(s.Events, event)

		case <-s.Ticker.C:
			s.sendReq()
		}
	}
}

// todo : handle error
func (s *Synchronizer) sendReq() {
	if len(s.NewSuiteEvent) > 0 {
		err := s.sendNewSuitesReq(makeNewSuitesReq(s.NewSuiteEvent))
		if err != nil {
			log.Println(err)
		}
		s.NewSuiteEvent = make([]domain.EventData, 0)
	}

	if len(s.Events) > 0 {
		err := s.sendEventsReq(makeEventsReq(s.Events))
		if err != nil {
			log.Println(err)
		}
		s.Events = make([]domain.EventData, 0)
	}
}

func makeNewSuitesReq(Files []domain.EventData) []byte {

	newSuites := make(map[string][]dto.Event)

	for _, file := range Files {
		if _, ok := newSuites[file.RootName]; !ok {
			newSuites[file.RootName] = make([]dto.Event, 0)
		}

		newSuites[file.RootName] = append(newSuites[file.RootName], dto.ToEvent(file))
	}

	var newSuitesReq dto.NewSuiteReq

	for rootName, files := range newSuites {
		newSuite := dto.Suite{
			Name:  rootName,
			Files: files,
		}
		newSuitesReq.Suites = append(newSuitesReq.Suites, newSuite)
	}

	jsonData, _ := json.Marshal(newSuitesReq)

	return jsonData
}

func makeEventsReq(Events []domain.EventData) []byte {
	var events dto.EventReq

	for _, event := range Events {
		d := dto.ToEvent(event)
		events.Events = append(events.Events, d)
	}

	jsonData, _ := json.Marshal(events)

	return jsonData
}

func (s *Synchronizer) sendNewSuitesReq(data []byte) error {

	req, err := http.NewRequest("POST", "http://localhost:3334/new", bytes.NewBuffer(data))
	if err != nil {
		return fmt.Errorf("failed to create a new request : %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send request : %w", err)
	}

	if resp.Status != "201 Created" {
		return fmt.Errorf("error occured in creating new suites : %w", err)
	}

	return nil
}

func (s *Synchronizer) sendEventsReq(data []byte) error {

	req, err := http.NewRequest("POST", "http://localhost:3334/sync", bytes.NewBuffer(data))
	if err != nil {
		return fmt.Errorf("failed to create a new request : %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send request : %w", err)
	}

	if resp.Status != "200 OK" {
		return fmt.Errorf("error occured in syncing : %w", err)
	}

	return nil
}

// // todo : make 2 requests instead of one
// func (s *Synchronizer) sendReq() error {
// 	newSuites, events := makeReq(s.NewSuiteEvent, s.Events)

// 	if len(newSuites.Suites) > 0 {

// 		jsonData, _ := json.Marshal(newSuites)

// 		req, err := http.NewRequest("POST", "http://localhost:3334/new", bytes.NewBuffer(jsonData))
// 		if err != nil {
// 			return fmt.Errorf("failed to create a new request : %w", err)
// 		}
// 		req.Header.Set("Content-Type", "application/json")

// 		resp, err := s.httpClient.Do(req)
// 		if err != nil {
// 			return fmt.Errorf("failed to send request : %w", err)
// 		}

// 		if resp.Status != "201 Created" {
// 			return fmt.Errorf("error occured in creating new suites : %w", err)
// 		}
// 	}

// 	if len(events.Events) > 0 {

// 		jsonData, _ := json.Marshal(events)
// 		req, err := http.NewRequest("POST", "http://localhost:3334/sync", bytes.NewBuffer(jsonData))
// 		if err != nil {
// 			return fmt.Errorf("failed to create a new request : %w", err)
// 		}
// 		req.Header.Set("Content-Type", "application/json")
// 		resp, err := s.httpClient.Do(req)
// 		if err != nil {
// 			return fmt.Errorf("failed to send request : %w", err)
// 		}

// 		if resp.Status != "200 OK" {
// 			return fmt.Errorf("error occured in syncing : %w", err)
// 		}
// 	}

// 	return nil
// }

// func makeReq(newSuiteEvents []domain.EventData, normalEvents []domain.EventData) (dto.SuiteReq, dto.EventReq) {

// 	var newSuites dto.SuiteReq

// 	// if len(newSuiteEvents) > 0 {

// 	// 	for _, newSuite := range newSuiteEvents {
// 	// 		d := dto.ToNewSuiteReq(newSuite)
// 	// 		newSuites.Suites = append(newSuites.Suites, d)
// 	// 	}

// 	// }

// 	if len(normalEvents) > 0 {

// 		for _, event := range normalEvents {
// 			d := dto.ToEvent(event)
// 			events.Events = append(events.Events, d)
// 		}
// 	}

// 	return newSuites, events
// }
