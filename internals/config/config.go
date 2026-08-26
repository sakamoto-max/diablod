package config

import (
	"log"
	"os"

	"github.com/go-playground/validator/v10"
	"github.com/sakamoto-max/diablod/internals/env"
)

type Config struct {
	HTTP HTTP `validate:"required"`
}

type HTTP struct {
	Port string `validate:"required"`
}

func New() *Config {

	env.Load("../../app.env")

	http := HTTP{
		Port: os.Getenv("HTTP_PORT"),
	}

	config := &Config{
		HTTP: http,
	}

	newValidator := validator.New()

	err := newValidator.Struct(config)
	if err != nil {
		log.Fatal(err)
	}

	return config

}
