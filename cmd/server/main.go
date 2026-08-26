package main

import (
	"github.com/sakamoto-max/diablod/internals/app"
	"github.com/sakamoto-max/diablod/internals/config"
)

func main() {
	config := config.New()
	app := app.NewApp(config)
	app.Run()
}
