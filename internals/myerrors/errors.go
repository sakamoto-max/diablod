package myerrors

type WatcherErr struct {
	Err      error
}

func (e WatcherErr) Error() string {
	return e.Err.Error()
}
