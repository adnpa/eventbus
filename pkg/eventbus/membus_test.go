package eventbus_test

import (
	"testing"

	"github.com/adnpa/eventbus/pkg/eventbus"
)

// import (
// 	"testing"
// 	"time"

// 	"github.com/adnpa/eventbus/pkg/eventbus"
// )

// func TestNew(t *testing.T) {
// 	bus := eventbus.New()
// 	if bus == nil {
// 		t.Log("New EventBus not created!")
// 		t.Fail()
// 	}
// }

// func TestHasCallback(t *testing.T) {
// 	bus := eventbus.New()
// 	bus.Subscribe("topic", func() {})
// 	if bus.HasCallback("topic_topic") {
// 		t.Fail()
// 	}
// 	if !bus.HasCallback("topic") {
// 		t.Fail()
// 	}
// }

func TestSubscribe(t *testing.T) {
	bus := eventbus.New[string]()
	f := func(s string) {}
	if bus.Subscribe("topic", f) != nil {
		t.Fail()
	}
	// if bus.Subscribe("topic", "String") == nil {
	// 	t.Fail()
	// }
}

// func TestSubscribeOnce(t *testing.T) {
// 	bus := eventbus.New()
// 	if bus.SubscribeOnce("topic", func() {}) != nil {
// 		t.Fail()
// 	}
// 	if bus.SubscribeOnce("topic", "String") == nil {
// 		t.Fail()
// 	}
// }

// func TestSubscribeOnceAndManySubscribe(t *testing.T) {
// 	bus := eventbus.New()
// 	event := "topic"
// 	flag := 0
// 	fn := func() { flag += 1 }
// 	bus.SubscribeOnce(event, fn)
// 	bus.Subscribe(event, fn)
// 	bus.Subscribe(event, fn)
// 	bus.Publish(event)

// 	if flag != 3 {
// 		t.Fail()
// 	}
// }

// func TestUnsubscribe(t *testing.T) {
// 	bus := eventbus.New()
// 	handler := func() {}
// 	bus.Subscribe("topic", handler)
// 	if bus.Unsubscribe("topic", handler) != nil {
// 		t.Fail()
// 	}
// 	if bus.Unsubscribe("topic", handler) == nil {
// 		t.Fail()
// 	}
// }

// type handler struct {
// 	val int
// }

// func (h *handler) Handle() {
// 	h.val++
// }

// func TestUnsubscribeMethod(t *testing.T) {
// 	bus := eventbus.New()
// 	h := &handler{val: 0}

// 	bus.Subscribe("topic", h.Handle)
// 	bus.Publish("topic")
// 	if bus.Unsubscribe("topic", h.Handle) != nil {
// 		t.Fail()
// 	}
// 	if bus.Unsubscribe("topic", h.Handle) == nil {
// 		t.Fail()
// 	}
// 	bus.Publish("topic")
// 	bus.WaitAsync()

// 	if h.val != 1 {
// 		t.Fail()
// 	}
// }

type MyEventType struct {
	A   int
	Err error
}

func TestPublish(t *testing.T) {
	// bus := eventbus.New[struct{a int, err error}{}]()
	bus := eventbus.New[MyEventType]()
	f := func(s MyEventType) {
		if s.A != 10 {
			t.Fail()
		}

		if s.Err != nil {
			t.Fail()
		}
	}
	bus.Subscribe("topic", f)
	bus.Publish("topic", MyEventType{A: 10, Err: nil})
}

// func TestSubcribeOnceAsync(t *testing.T) {
// 	results := make([]int, 0)

// 	bus := eventbus.New()
// 	bus.SubscribeOnceAsync("topic", func(a int, out *[]int) {
// 		*out = append(*out, a)
// 	})

// 	bus.Publish("topic", 10, &results)
// 	bus.Publish("topic", 10, &results)

// 	bus.WaitAsync()

// 	if len(results) != 1 {
// 		t.Fail()
// 	}

// 	if bus.HasCallback("topic") {
// 		t.Fail()
// 	}
// }

// func TestSubscribeAsyncTransactional(t *testing.T) {
// 	results := make([]int, 0)

// 	bus := eventbus.New()
// 	bus.SubscribeAsync("topic", func(a int, out *[]int, dur string) {
// 		sleep, _ := time.ParseDuration(dur)
// 		time.Sleep(sleep)
// 		*out = append(*out, a)
// 	}, true)

// 	bus.Publish("topic", 1, &results, "1s")
// 	bus.Publish("topic", 2, &results, "0s")

// 	bus.WaitAsync()

// 	if len(results) != 2 {
// 		t.Fail()
// 	}

// 	if results[0] != 1 || results[1] != 2 {
// 		t.Fail()
// 	}
// }

// func TestSubscribeAsync(t *testing.T) {
// 	results := make(chan int)

// 	bus := eventbus.New()
// 	bus.SubscribeAsync("topic", func(a int, out chan<- int) {
// 		out <- a
// 	}, false)

// 	bus.Publish("topic", 1, results)
// 	bus.Publish("topic", 2, results)

// 	numResults := 0

// 	go func() {
// 		for range results {
// 			numResults++
// 		}
// 	}()

// 	bus.WaitAsync()
// 	println(2)

// 	time.Sleep(10 * time.Millisecond)

// 	// todo race detected during execution of test
// 	//if numResults != 2 {
// 	//	t.Fail()
// 	//}
// }
