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

func NewSynchronizer(ctx context.Context, workersChan <-chan domain.EventData, ticker *time.Ticker) *Synchronizer {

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
			err := s.sendReq()
			if err != nil {
				log.Println(err)
			}
			return
		case event := <-s.WorkersChan:

			if event.Name == domain.NewSuite {
				s.NewSuiteEvent = append(s.NewSuiteEvent, event)
				continue
			}

			s.Events = append(s.Events, event)

		case <-s.Ticker.C:

			fmt.Println("ticker signal received")
			err := s.sendReq()
			if err != nil {
				fmt.Println("error occured")
				fmt.Println(err)
				continue
			}

			s.NewSuiteEvent = make([]domain.EventData, 0)
			s.Events = make([]domain.EventData, 0)
		}
	}
}

func (s *Synchronizer) sendReq() error {
	newSuites, events := makeReq(s.NewSuiteEvent, s.Events)

	if len(newSuites.Suites) > 0 {

		jsonData, _ := json.Marshal(newSuites)

		req, err := http.NewRequest("POST", "http://localhost:3334/new", bytes.NewBuffer(jsonData))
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
	}

	if len(events.Events) > 0 {

		jsonData, _ := json.Marshal(events)
		req, err := http.NewRequest("POST", "http://localhost:3334/sync", bytes.NewBuffer(jsonData))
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
	}

	return nil

}

func makeReq(newSuiteEvents []domain.EventData, normalEvents []domain.EventData) (dto.SuiteReq, dto.EventReq) {

	var newSuites dto.SuiteReq
	var events dto.EventReq

	if len(newSuiteEvents) > 0 {

		for _, newSuite := range newSuiteEvents {
			d := dto.ToNewSuiteReq(newSuite)
			newSuites.Suites = append(newSuites.Suites, d)
		}

	}

	if len(normalEvents) > 0 {

		for _, event := range normalEvents {
			d := dto.ToEventReq(event)
			events.Events = append(events.Events, d)
		}
	}

	return newSuites, events
}
