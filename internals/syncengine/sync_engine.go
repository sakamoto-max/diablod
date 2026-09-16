package syncengine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/sakamoto-max/diablod/internals/logger"
	"github.com/sakamoto-max/diablod/internals/store"

	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
)

type SyncEngine struct {
	ctx           context.Context
	workersChan   chan domain.EventData
	client        *http.Client
	LambdaHost    string
	LambdaPort    string
	ticker        *time.Ticker
	Events        []domain.EventData
	NewSuiteEvent []domain.EventData
	logger        *logger.Logger
	store         *store.Store
}

func New(ctx context.Context, workersChan chan domain.EventData, ticker *time.Ticker, lambdaHost string, lambdaPort string, logger *logger.Logger, store *store.Store) *SyncEngine {
	client := &http.Client{}

	return &SyncEngine{
		ctx:           ctx,
		client:        client,
		LambdaHost:    lambdaHost,
		LambdaPort:    lambdaPort,
		workersChan:   workersChan,
		ticker:        ticker,
		Events:        make([]domain.EventData, 0),
		NewSuiteEvent: make([]domain.EventData, 0),
		logger:        logger,
		store:         store,
	}
}

func (s *SyncEngine) Start(wg *sync.WaitGroup) {
	defer wg.Done()

	s.logger.Info("sync engine has started")

	for {
		select {
		case <-s.ctx.Done():
			s.sendReq()
			return

		case event := <-s.workersChan:

			if event.Name == domain.NewSuite {
				s.NewSuiteEvent = append(s.NewSuiteEvent, event)
				continue
			}

			s.Events = append(s.Events, event)

		case <-s.ticker.C:
			s.sendReq()
			s.Events = make([]domain.EventData, 0)
			s.NewSuiteEvent = make([]domain.EventData, 0)
		}
	}
}

func (s *SyncEngine) sendReq() {
	if len(s.NewSuiteEvent) > 0 {

		newSuitesReq := s.makeSuitesReq()

		s.logger.Info("sending new suite req to remote server")

		err := s.sendNewSuitesReq(newSuitesReq)
		if err != nil {
			s.logger.Errorf("failed to sync new suites with remote server : %v", err)
		} else {
			s.logger.Info("successfully sent new suite req to remote server")
		}
	}

	if len(s.Events) > 0 {
		eventsReq := s.makeEventsReq(s.Events)

		s.logger.Info("sending events req to remote server")

		err := s.sendEventsReq(eventsReq)
		if err != nil {
			s.logger.Errorf("failed to sync events with remote server : %v", err)
		} else {
			s.logger.Info("successfully sent events req to remote server")
		}
		s.Events = make([]domain.EventData, 0)

	}
}

func (s *SyncEngine) makeSuitesReq() []byte {

	newSuites := make(map[string][]dto.Event)

	for _, file := range s.NewSuiteEvent {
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

	jsonData, err := json.Marshal(newSuitesReq)
	if err != nil {
		s.logger.Errorf("failed to marshal new suites request : %v", err)
	}

	return jsonData
}

func (s *SyncEngine) makeEventsReq(Events []domain.EventData) []byte {
	var events dto.EventReq

	for _, event := range Events {
		d := dto.ToEvent(event)
		events.Events = append(events.Events, d)
	}

	jsonData, _ := json.Marshal(events)

	return jsonData
}

func (s *SyncEngine) sendNewSuitesReq(data []byte) error {

	lambdaUrl := "http://" + s.LambdaHost + ":" + s.LambdaPort + "/new"

	req, err := http.NewRequest("POST", lambdaUrl, bytes.NewBuffer(data))
	if err != nil {
		return fmt.Errorf("failed to create a new request : %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	
	req.Header.Set("Authorization", s.store.GetToken())

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send request : %w", err)
	}

	if resp.StatusCode != 201 {
		return fmt.Errorf("error occured in creating new suites")
	}

	return nil
}

func (s *SyncEngine) sendEventsReq(data []byte) error {

	lambdaUrl := "http://" + s.LambdaHost + ":" + s.LambdaPort + "/sync"

	req, err := http.NewRequest("POST", lambdaUrl, bytes.NewBuffer(data))
	if err != nil {
		return fmt.Errorf("failed to create a new request : %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", s.store.GetToken())
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send request : %w", err)
	}

	if resp.Status != "200 OK" {
		return fmt.Errorf("error occured in syncing : %w", err)
	}

	return nil
}

// func Batch(data []domain.EventData) []domain.EventData {

// }
