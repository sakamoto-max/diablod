package logger

// import (
// 	"fmt"
// 	"io"
// 	"log"
// 	"os"
// )

// type Logger struct {
// 	output io.Writer
// }

// func New(output string) *Logger {

// }


// type ToFileWriter struct {
// 	to       string
// 	filePath string
// }

// func (w *ToFileWriter) Write(data []byte) (n int, err error) {

// 	pastData, err := os.ReadFile(w.filePath)
// 	if err != nil {
// 		// todo
// 		return 0, fmt.Errorf("failed to read the logsFile : %w", err)
// 	}

// 	data = append(pastData, data...)

// 	err = os.WriteFile(w.filePath, data, 0644)
// 	if err != nil {
// 		return 0, fmt.Errorf("failed to write to the logsFile : %w", err)
// 	}

// 	return 0, nil
// }

// type ToConsoleWriter struct {

// }

// func (w *ToConsoleWriter) Write(data []byte) (n int, err error) {
// 	log.Println(string(data))
// 	return 0, nil
// }
