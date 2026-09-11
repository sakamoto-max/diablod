package suitesmanager

import (
	"sync"

	"github.com/sakamoto-max/diablod/internals/domain"
	"github.com/sakamoto-max/diablod/internals/domain/dto"
	"github.com/sakamoto-max/diablod/internals/logger"
	"github.com/sakamoto-max/diablod/internals/store"
)

type SuiteManager struct {
	numberOfWorkers int
	workers         []Worker
	workersChan     chan domain.EventData
	logger          *logger.Logger
}

func New(numberOfWorkers int, store *store.Store, logger *logger.Logger) *SuiteManager {

	workersChan := make(chan domain.EventData, numberOfWorkers*2)

	workers := MakeWorkers(numberOfWorkers, workersChan, store, logger)

	return &SuiteManager{
		numberOfWorkers: numberOfWorkers,
		workers:         workers,
		workersChan:     workersChan,
		logger:          logger, 
	}
}

func (s *SuiteManager) UpdateSuites(events []domain.EventData) {

	var workersWg sync.WaitGroup
	for _, worker := range s.workers {
		workersWg.Add(1)
		go worker.Start(&workersWg, "")
	}

	for _, event := range events {
		s.workersChan <- event
	}

	close(s.workersChan)

	workersWg.Wait()
}

// todo : create a chan for worker errors.
// if any error occurs, stop the workers and remove all the files created
func (s *SuiteManager) CreateSuite(parentPath string, suite dto.Suite) {

	var workersWg sync.WaitGroup
	for _, worker := range s.workers {
		workersWg.Add(1)
		go worker.Start(&workersWg, parentPath)
	}

	for _, event := range suite.Files {
		s.workersChan <- dto.ToDomainEventAndCreatedEvent(event)
	}

	close(s.workersChan)

	workersWg.Wait()
}
