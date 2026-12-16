package mtest

import (
	"context"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"
)

type ClientType int

const (
	Mock ClientType = iota
)

type Options struct {
	clientType ClientType
}

func NewOptions() *Options { return &Options{} }

func (op *Options) ClientType(ct ClientType) *Options {
	op.clientType = ct
	return op
}

type T struct {
	*testing.T
	Client *mongo.Client

	clientType ClientType
	deployment *drivertest.MockDeployment
	mu         sync.Mutex
	started    []*event.CommandStartedEvent
}

// New mirrors upstream mtest.New: it skips under -short and returns a T whose
// Client is created per Run subtest, not here.
func New(wrapped *testing.T, opts ...*Options) *T {
	if testing.Short() {
		wrapped.Skip("skipping mock test in short mode")
	}
	o := NewOptions()
	for _, opt := range opts {
		if opt != nil {
			o = opt
		}
	}
	return &T{T: wrapped, clientType: o.clientType}
}

func (mt *T) Run(name string, callback func(mt *T)) {
	mt.T.Run(name, func(sub *testing.T) {
		mt.mu.Lock()
		mt.started = nil
		mt.mu.Unlock()

		mt.deployment = drivertest.NewMockDeployment()
		clientOpts := options.Client().
			SetMonitor(&event.CommandMonitor{
				Started: func(_ context.Context, evt *event.CommandStartedEvent) {
					mt.mu.Lock()
					defer mt.mu.Unlock()
					mt.started = append(mt.started, evt)
				},
			})
		// v2 has no SetDeployment setter; the field is exported and upstream
		// mtest assigns it directly (A20).
		clientOpts.Deployment = mt.deployment
		clientOpts.PoolMonitor = nil

		client, err := mongo.Connect(clientOpts)
		if err != nil {
			sub.Fatalf("connect mock client: %v", err)
		}
		mt.Client = client
		defer func() { _ = client.Disconnect(context.Background()) }()

		callback(mt)
	})
}

func (mt *T) AddMockResponses(responses ...bson.D) {
	mt.deployment.AddResponses(responses...)
}

func (mt *T) GetStartedEvent() *event.CommandStartedEvent {
	mt.mu.Lock()
	defer mt.mu.Unlock()
	if len(mt.started) == 0 {
		return nil
	}
	evt := mt.started[0]
	mt.started = mt.started[1:]
	return evt
}

func (mt *T) GetAllStartedEvents() []*event.CommandStartedEvent {
	mt.mu.Lock()
	defer mt.mu.Unlock()
	return mt.started
}
