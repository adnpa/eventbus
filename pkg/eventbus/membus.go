package eventbus

import (
	"fmt"
	"sync"

	"github.com/google/uuid"
)

// EventBus - box for handlers and callbacks.
type EventBus[T any] struct {
	handlers map[string][]*handler[T]
	lock     sync.Mutex // a lock for the map
	wg       sync.WaitGroup
}

type handler[T any] struct {
	id            string
	callBack      Fn[T]
	flagOnce      bool
	async         bool
	transactional bool
	sync.Mutex    // lock for an event handler - useful for running async callbacks serially
}

// New returns new EventBus with empty handlers.
func New[T any]() Bus[T] {
	b := &EventBus[T]{
		make(map[string][]*handler[T]),
		sync.Mutex{},
		sync.WaitGroup{},
	}
	return b
}

// doSubscribe handles the subscription logic and is utilized by the public Subscribe functions
func (bus *EventBus[T]) doSubscribe(topic string, handler *handler[T]) error {
	bus.lock.Lock()
	defer bus.lock.Unlock()
	handler.id = uuid.New().String()
	bus.handlers[topic] = append(bus.handlers[topic], handler)
	return nil
}

// Subscribe subscribes to a topic.
// Returns error if `fn` is not a function.
func (bus *EventBus[T]) Subscribe(topic string, fn Fn[T]) error {
	return bus.doSubscribe(topic, &handler[T]{
		callBack: fn, flagOnce: false, async: false, transactional: false,
	})
}

// SubscribeAsync subscribes to a topic with an asynchronous callback
// Transactional determines whether subsequent callbacks for a topic are
// run serially (true) or concurrently (false)
// Returns error if `fn` is not a function.
func (bus *EventBus[T]) SubscribeAsync(topic string, fn Fn[T], transactional bool) error {
	return bus.doSubscribe(topic, &handler[T]{
		// fn, false, true, transactional, sync.Mutex{},
		callBack: fn, flagOnce: false, async: true, transactional: transactional,
	})
}

// SubscribeOnce subscribes to a topic once. Handler will be removed after executing.
// Returns error if `fn` is not a function.
func (bus *EventBus[T]) SubscribeOnce(topic string, fn Fn[T]) error {
	return bus.doSubscribe(topic, &handler[T]{
		callBack: fn, flagOnce: true, async: false, transactional: false,
	})
}

// SubscribeOnceAsync subscribes to a topic once with an asynchronous callback
// Handler will be removed after executing.
// Returns error if `fn` is not a function.
func (bus *EventBus[T]) SubscribeOnceAsync(topic string, fn Fn[T]) error {
	return bus.doSubscribe(topic, &handler[T]{
		callBack: fn, flagOnce: true, async: true, transactional: false,
	})
}

// HasCallback returns true if exists any callback subscribed to the topic.
func (bus *EventBus[T]) HasCallback(topic string) bool {
	bus.lock.Lock()
	defer bus.lock.Unlock()
	_, ok := bus.handlers[topic]
	if ok {
		return len(bus.handlers[topic]) > 0
	}
	return false
}

// Unsubscribe removes callback defined for a topic.
// Returns error if there are no callbacks subscribed to the topic.
func (bus *EventBus[T]) Unsubscribe(topic string, id string) error {
	bus.lock.Lock()
	defer bus.lock.Unlock()
	if _, ok := bus.handlers[topic]; ok && len(bus.handlers[topic]) > 0 {
		bus.removeHandler(topic, bus.findHandlerIdx(topic, id))
		return nil
	}
	return fmt.Errorf("topic %s doesn't exist", topic)
}

// Publish executes callback defined for a topic. Any additional argument will be transferred to the callback.
func (bus *EventBus[T]) Publish(topic string, args T) {
	bus.lock.Lock() // will unlock if handler is not found or always after setUpPublish
	defer bus.lock.Unlock()
	if handlers, ok := bus.handlers[topic]; ok && 0 < len(handlers) {
		// Handlers slice may be changed by removeHandler and Unsubscribe during iteration,
		// so make a copy and iterate the copied slice.
		copyHandlers := make([]*handler[T], len(handlers))
		copy(copyHandlers, handlers)
		for i, handler := range copyHandlers {
			if handler.flagOnce {
				bus.removeHandler(topic, i)
			}
			if !handler.async {
				bus.doPublish(handler, args)
			} else {
				bus.wg.Add(1)
				if handler.transactional {
					bus.lock.Unlock()
					handler.Lock()
					bus.lock.Lock()
				}
				go bus.doPublishAsync(handler, args)
			}
		}
	}
}

func (bus *EventBus[T]) doPublish(handler *handler[T], evnetData T) {
	// passedArguments := bus.setUpPublish(handler, args...)
	handler.callBack(evnetData)
}

func (bus *EventBus[T]) doPublishAsync(handler *handler[T], evnetData T) {
	defer bus.wg.Done()
	if handler.transactional {
		defer handler.Unlock()
	}
	bus.doPublish(handler, evnetData)
}

func (bus *EventBus[T]) removeHandler(topic string, idx int) {
	if _, ok := bus.handlers[topic]; !ok {
		return
	}
	l := len(bus.handlers[topic])

	if !(0 <= idx && idx < l) {
		return
	}

	copy(bus.handlers[topic][idx:], bus.handlers[topic][idx+1:])
	bus.handlers[topic][l-1] = nil // or the zero value of T
	bus.handlers[topic] = bus.handlers[topic][:l-1]
}

func (bus *EventBus[T]) findHandlerIdx(topic string, id string) int {
	if _, ok := bus.handlers[topic]; ok {
		for idx, handler := range bus.handlers[topic] {
			if handler.id == id {
				return idx
			}
		}
	}
	return -1
}

// func (bus *EventBus[T]) setUpPublish(callback *handler, args ...interface{}) []reflect.Value {
// 	funcType := callback.callBack.Type()
// 	passedArguments := make([]reflect.Value, len(args))
// 	for i, v := range args {
// 		if v == nil {
// 			passedArguments[i] = reflect.New(funcType.In(i)).Elem()
// 		} else {
// 			passedArguments[i] = reflect.ValueOf(v)
// 		}
// 	}
// 	return passedArguments
// }

// WaitAsync waits for all async callbacks to complete
func (bus *EventBus[T]) WaitAsync() {
	bus.wg.Wait()
}
