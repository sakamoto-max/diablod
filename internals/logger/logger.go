package logger

import (
	"log"
	"os"
)


type Logger struct {
	log *log.Logger
}

func New() *Logger {
	return &Logger{
		log: log.New(os.Stdout, "", log.LstdFlags),
	}
}

func (l *Logger) Info(message string) {
	l.log.Println("[INFO] " + message)
}

func (l *Logger) Infof(message string, args ...interface{}) {
	l.log.Printf("[INFO] "+message, args...)
}

func (l *Logger) Errorf(message string, args ...interface{}) {
	l.log.Printf("[ERROR] "+message, args...)
}

func (l *Logger) Error(message string) {
	log.Println("[ERROR] " + message)
}

func (l *Logger) Fatalf(message string, args ...interface{}) {
	l.log.Fatalf("[FATAL] "+message, args...)
}

func (l *Logger) Fatal(message string) {
	l.log.Fatal("[FATAL] " + message)
}