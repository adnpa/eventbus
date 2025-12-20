package eventbus

// Fn defines the event handler function signature
type Fn[T any] func(args T)

// BusSubscriber defines subscription-related bus behavior
type BusSubscriber[T any] interface {
	Subscribe(topic string, fn Fn[T]) error
	SubscribeAsync(topic string, fn Fn[T], transactional bool) error
	SubscribeOnce(topic string, fn Fn[T]) error
	SubscribeOnceAsync(topic string, fn Fn[T]) error
	Unsubscribe(topic string, id string) error
}

// BusPublisher defines publishing-related bus behavior
type BusPublisher[T any] interface {
	Publish(topic string, args T)
}

// BusController defines bus control behavior (checking handler's presence, synchronization)
type BusController interface {
	HasCallback(topic string) bool
	WaitAsync()
}

// Bus englobes global (subscribe, publish, control) bus behavior
type Bus[T any] interface {
	BusController
	BusSubscriber[T]
	BusPublisher[T]
}
