package config

import (
	"os"
	"strconv"

	"github.com/go-playground/validator/v10"
	"github.com/sakamoto-max/diablod/internals/env"
	"github.com/sakamoto-max/diablod/internals/logger"
)

type Config struct {
	HTTP               HTTP             `validate:"required"`
	WatcherConfig      WatcherConf      `validate:"required"`
	SynchronizerConfig SynchronizerConf `validate:"required"`
	DiabloConfig       DiabloConf       `validate:"required"`
	WorkersConfig      WorkersConf      `validate:"required"`
	LambdaConfig       LambdaConf       `validate:"required"`
	Logger             *logger.Logger
	RegistrationCode   string `validate:"required"`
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
	Host string `validate:"required"`
	Port string `validate:"required"`
}

func New() *Config {

	logger := logger.New()

	env.Load("../../app.env")

	http := HTTP{
		Port: os.Getenv("HTTP_PORT"),
	}

	numberOfWorkers := os.Getenv("NUMBER_OF_WORKERS")
	numberOfWorkersInt, err := strconv.Atoi(numberOfWorkers)
	if err != nil {
		logger.Fatalf("failed to convert number of workers to int : %w", err)
	}

	workersConfig := WorkersConf{
		NumberOfWorkers: numberOfWorkersInt,
	}

	diabloConfig := DiabloConf{}

	watcherTickerTimeInSeconds := os.Getenv("WATCHER_TICKER_TIME_IN_SECONDS")
	watcherTickerTimeInSecondsInt, err := strconv.Atoi(watcherTickerTimeInSeconds)
	if err != nil {
		logger.Fatalf("failed to convert watcher ticker time to int : %w", err)
	}

	watcherConfig := WatcherConf{
		TickerTimeInSeconds: watcherTickerTimeInSecondsInt,
	}

	synchronizerTickerTimeInSeconds := os.Getenv("SYNCHRONIZER_TICKER_TIME_IN_SECONDS")
	synchronizerTickerTimeInSecondsInt, err := strconv.Atoi(synchronizerTickerTimeInSeconds)
	if err != nil {
		logger.Fatalf("failed to convert synchronizer ticker time to int : %w", err)
	}

	synchronizerConfig := SynchronizerConf{
		TickerTimeInSeconds: synchronizerTickerTimeInSecondsInt,
	}

	lambdaConfig := LambdaConf{
		Host: os.Getenv("LAMBDA_HOST"),
		Port: os.Getenv("LAMBDA_PORT"),
	}

	registrationCode := os.Getenv("REGISTRATION_CODE")

	config := &Config{
		HTTP:               http,
		DiabloConfig:       diabloConfig,
		WatcherConfig:      watcherConfig,
		SynchronizerConfig: synchronizerConfig,
		WorkersConfig:      workersConfig,
		LambdaConfig:       lambdaConfig,
		Logger:             logger,
		RegistrationCode:   registrationCode,
	}

	newValidator := validator.New()

	err = newValidator.Struct(config)
	if err != nil {
		logger.Fatal(err.Error())
	}

	return config
}
