package suitesmanager

import (
	"sync"

	"github.com/sakamoto-max/diablod/internals/domain"
)

type SuiteManager struct {
	numberOfWorkers int
	workers         []Worker
	workersChan     chan domain.EventData
}

func New(numberOfWorkers int) *SuiteManager {

	workersChan := make(chan domain.EventData, numberOfWorkers*2)

	workers := MakeWorkers(numberOfWorkers, workersChan)

	return &SuiteManager{
		numberOfWorkers: numberOfWorkers,
		workers:         workers,
		workersChan:     workersChan,
	}
}

func (s *SuiteManager) UpdateSuites(events []domain.EventData) {

	var workersWg sync.WaitGroup
	for _, worker := range s.workers {
		workersWg.Add(1)
		go worker.Start(&workersWg)
	}

	for _, event := range events {
		s.workersChan <- event
	}

	close(s.workersChan)

	workersWg.Wait()
}
