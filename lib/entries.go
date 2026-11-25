package lib

import "fmt"

type EntriesInterface interface {
	Init()
	CheckJob(string) bool
	GetJob(string) JobHandler
	PushJob(string, JobHandler) error
}

type entries map[string]JobHandler

func NewEntriesInterface() EntriesInterface {
	return &entries{}
}

func (e *entries) Init() {
	e = new(entries)
}

func (e *entries) CheckJob(jobName string) bool {
	if _, ok := (*e)[jobName]; !ok {
		return false
	}
	return true
}

func (e *entries) GetJob(jobName string) JobHandler {
	return (*e)[jobName]
}

func (e *entries) PushJob(jobName string, handler JobHandler) error {
	if e.CheckJob(jobName) {
		return fmt.Errorf("job already exists!")
	}

	(*e)[jobName] = handler

	return nil
}
