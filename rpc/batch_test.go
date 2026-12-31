package rpc

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type batchTestService struct{}

func (*batchTestService) Echo(_ Request, input *string, reply *string) error {
	*reply = *input
	return nil
}

func (*batchTestService) Fail(_ Request, _ *string, _ *string) error {
	return errors.New("expected error")
}

func TestBatchUsesNormalDispatcherAndPerOperationPermission(t *testing.T) {
	codec := &codecStub{newTransportStub()}
	registry := NewRegistry()
	Bind(registry, "batchTestService.Echo", (&batchTestService{}).Echo)
	Bind(registry, "batchTestService.Fail", (&batchTestService{}).Fail)
	registry.SetErrorMapper(func(_ string, _ any, err error) error {
		return errors.New("mapped: " + err.Error())
	})
	permission := AllowOnly("batchTestService.Echo", "batchTestService.Fail")
	endpoint := NewEndpointWithPerm(codec, registry, permission)
	done := serveEndpoint(t, endpoint)
	defer func() { _ = endpoint.Close(); <-done }()

	codec.reads <- transportRead{msg: Message{
		ID:   5,
		Func: BatchFunction,
		Args: BatchRequest{Calls: []BatchOperation{
			{Method: "batchTestService.Echo", Args: "first"},
			{Method: "batchTestService.Forbidden", Args: "denied"},
			{Method: "batchTestService.Fail", Args: "failure"},
			{Method: "batchTestService.Echo", Args: "last"},
		}},
	}}
	response := receiveMessage(t, codec.writes)
	batch, ok := response.Result.(BatchResponse)
	if response.ID != 5 || !ok || len(batch.Results) != 4 {
		t.Fatalf("batch response: %#v", response)
	}
	if value, ok := batch.Results[0].Result.(*string); !ok || *value != "first" {
		t.Fatalf("first result: %#v", batch.Results[0])
	}
	if batch.Results[1].Error == nil || !strings.Contains(batch.Results[1].Error.Msg, "forbidden") {
		t.Fatalf("permission bypass: %#v", batch.Results[1])
	}
	if batch.Results[2].Error == nil || !strings.Contains(batch.Results[2].Error.Msg, "mapped:") {
		t.Fatalf("error mapper bypass: %#v", batch.Results[2])
	}
	if value, ok := batch.Results[3].Result.(*string); !ok || *value != "last" {
		t.Fatalf("last result: %#v", batch.Results[3])
	}
}

func TestCallBatchContextPreservesOrderAndValidatesInput(t *testing.T) {
	codec := &codecStub{newTransportStub()}
	endpoint := NewEndpoint(codec, nil)
	done := serveEndpoint(t, endpoint)
	defer func() { _ = endpoint.Close(); <-done }()

	if failures, err := endpoint.CallBatchContext(context.Background(), nil); err != nil || len(failures) != 0 {
		t.Fatalf("empty batch: %v %v", failures, err)
	}
	if _, err := endpoint.CallBatchContext(context.Background(), make([]BatchCall, maxBatchCalls+1)); err == nil {
		t.Fatal("oversized batch accepted")
	}
	if _, err := endpoint.CallBatchContext(context.Background(), []BatchCall{{Method: BatchFunction}}); err == nil {
		t.Fatal("recursive batch accepted")
	}

	var first, last string
	finished := make(chan error, 1)
	go func() {
		failures, err := endpoint.CallBatchContext(context.Background(), []BatchCall{
			{Method: "Service.Echo", Args: "first", Reply: &first},
			{Method: "Service.Fail", Args: "middle"},
			{Method: "Service.Echo", Args: "last", Reply: &last},
		})
		if err != nil {
			finished <- err
			return
		}
		if len(failures) != 3 || failures[0] != nil || failures[1] == nil || failures[2] != nil {
			finished <- errors.New("incorrect per-item failures")
			return
		}
		finished <- nil
	}()
	request := receiveMessage(t, codec.writes)
	if request.Func != BatchFunction || request.ID == 0 {
		t.Fatalf("batch request: %#v", request)
	}
	codec.reads <- transportRead{msg: Message{ID: request.ID, Result: BatchResponse{Results: []BatchResult{
		{Result: "first"},
		{Error: &Error{Msg: "middle failure"}},
		{Result: "last"},
	}}}}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if first != "first" || last != "last" {
		t.Fatalf("ordered replies: %q %q", first, last)
	}
}
