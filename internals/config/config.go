package config

import (
	"log"
	"os"
	"strconv"

	"github.com/go-playground/validator/v10"
	"github.com/sakamoto-max/diablod/internals/env"
)

type Config struct {
	HTTP               HTTP             `validate:"required"`
	WatcherConfig      WatcherConf      `validate:"required"`
	SynchronizerConfig SynchronizerConf `validate:"required"`
	DiabloConfig       DiabloConf       `validate:"required"`
	WorkersConfig      WorkersConf      `validate:"required"`
	LambdaConfig       LambdaConf       `validate:"required"`
}

type HTTP struct {
	Port string `validate:"required"`
}

type WatcherConf struct {
	TickerTimeInSeconds int `validate:"required"`
}
type SynchronizerConf struct {
	TickerTimeInSeconds int `validate:"required"`
}
type DiabloConf struct {
}

type WorkersConf struct {
	NumberOfWorkers int `validate:"required"`
}

type LambdaConf struct {
	// Url string `validate:"required"`
	Host string `validate:"required"`
	Port string `validate:"required"`
}

func New() *Config {

	env.Load("../../app.env")

	http := HTTP{
		Port: os.Getenv("HTTP_PORT"),
	}

	numberOfWorkers := os.Getenv("NUMBER_OF_WORKERS")
	numberOfWorkersInt, err := strconv.Atoi(numberOfWorkers)
	if err != nil {
		log.Fatal("failed to convert number of workers to int : %w", err)
	}

	workersConfig := WorkersConf{
		NumberOfWorkers: numberOfWorkersInt,
	}

	diabloConfig := DiabloConf{}

	watcherTickerTimeInSeconds := os.Getenv("WATCHER_TICKER_TIME_IN_SECONDS")
	watcherTickerTimeInSecondsInt, err := strconv.Atoi(watcherTickerTimeInSeconds)
	if err != nil {
		log.Fatal("failed to convert watcher ticker time to int : %w", err)
	}

	watcherConfig := WatcherConf{
		TickerTimeInSeconds: watcherTickerTimeInSecondsInt,
	}

	synchronizerTickerTimeInSeconds := os.Getenv("SYNCHRONIZER_TICKER_TIME_IN_SECONDS")
	synchronizerTickerTimeInSecondsInt, err := strconv.Atoi(synchronizerTickerTimeInSeconds)
	if err != nil {
		log.Fatal("failed to convert synchronizer ticker time to int : %w", err)
	}

	synchronizerConfig := SynchronizerConf{
		TickerTimeInSeconds: synchronizerTickerTimeInSecondsInt,
	}

	lambdaConfig := LambdaConf{
		Host: os.Getenv("LAMBDA_HOST"),
		Port: os.Getenv("LAMBDA_PORT"),
	}

	config := &Config{
		HTTP:               http,
		DiabloConfig:       diabloConfig,
		WatcherConfig:      watcherConfig,
		SynchronizerConfig: synchronizerConfig,
		WorkersConfig:      workersConfig,
		LambdaConfig:       lambdaConfig,
	}

	newValidator := validator.New()

	err = newValidator.Struct(config)
	if err != nil {
		log.Fatal(err)
	}

	return config
}
