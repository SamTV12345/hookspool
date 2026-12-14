// Package events verteilt "es hat sich etwas geändert"-Signale an die offenen Oberflächen.
package events

import "sync"

// Broker verteilt Änderungssignale. Mehrere Signale fallen zu einem zusammen,
// ein langsamer Empfänger bremst deshalb niemanden aus.
type Broker struct {
	mu   sync.Mutex
	subs map[chan struct{}]struct{}
}

// NewBroker erzeugt einen leeren Broker.
func NewBroker() *Broker {
	return &Broker{subs: map[chan struct{}]struct{}{}}
}

// Subscribe liefert einen Signalkanal und eine Funktion zum Abmelden.
func (b *Broker) Subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		delete(b.subs, ch)
		b.mu.Unlock()
	}
}

// Publish meldet eine Änderung.
func (b *Broker) Publish() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}
