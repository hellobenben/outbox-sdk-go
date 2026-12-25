package protocol

import (
	"errors"
	"fmt"
	"regexp"
)

var (
	ErrInvalidTopology    = errors.New("outbox protocol: invalid static topology")
	ErrUnauthorized       = errors.New("outbox protocol: unauthorized source, event type, or route")
	ErrUnsupportedVersion = errors.New("outbox protocol: unsupported event version")
)

var physicalPart = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*(\.[A-Za-z0-9][A-Za-z0-9_-]*)*$`)

// Target is one explicitly authorized source/event_type/route/version binding.
type Target struct {
	Source    string
	EventType string
	Route     string
	Versions  []uint64
}

// Destination is the single Iggy mapping for an event.
type Destination struct {
	Stream       string
	Topic        string
	PartitionKey string
}

type targetKey struct {
	source, eventType, route string
}

// Router contains only finite, pre-provisioned deployment mappings.
type Router struct {
	targets map[targetKey]map[uint64]struct{}
}

func NewRouter(targets []Target) (*Router, error) {
	if len(targets) == 0 {
		return nil, fmt.Errorf("%w: at least one target is required", ErrInvalidTopology)
	}
	router := &Router{targets: make(map[targetKey]map[uint64]struct{}, len(targets))}
	physical := make(map[string]targetKey, len(targets))
	for _, target := range targets {
		if !validPhysical(target.Source) || !validPhysical(target.EventType) ||
			(target.Route != "" && !validPhysical(target.Route)) || len(target.Versions) == 0 {
			return nil, fmt.Errorf("%w: invalid target %q/%q/%q or empty versions", ErrInvalidTopology, target.Source, target.EventType, target.Route)
		}
		key := targetKey{target.Source, target.EventType, target.Route}
		if _, exists := router.targets[key]; exists {
			return nil, fmt.Errorf("%w: duplicate target %q/%q/%q", ErrInvalidTopology, target.Source, target.EventType, target.Route)
		}
		versions := make(map[uint64]struct{}, len(target.Versions))
		for _, version := range target.Versions {
			if version == 0 {
				return nil, fmt.Errorf("%w: event versions must be positive", ErrInvalidTopology)
			}
			if _, duplicate := versions[version]; duplicate {
				return nil, fmt.Errorf("%w: duplicate version %d", ErrInvalidTopology, version)
			}
			versions[version] = struct{}{}
		}
		topic := target.EventType
		if target.Route != "" {
			topic += "." + target.Route
		}
		physicalKey := target.Source + "\x00" + topic
		if previous, collision := physical[physicalKey]; collision {
			return nil, fmt.Errorf("%w: topic collision between %+v and %+v", ErrInvalidTopology, previous, key)
		}
		physical[physicalKey] = key
		router.targets[key] = versions
	}
	return router, nil
}

// Resolve performs exact matching; it never normalizes or falls back to another topic.
func (r *Router) Resolve(event Envelope) (Destination, error) {
	if err := event.Validate(); err != nil {
		return Destination{}, err
	}
	route := ""
	if event.Route != nil {
		route = *event.Route
	}
	versions, ok := r.targets[targetKey{event.Source, event.EventType, route}]
	if !ok {
		return Destination{}, fmt.Errorf("%w: %s/%s/%s", ErrUnauthorized, event.Source, event.EventType, route)
	}
	if _, ok := versions[event.EventVersion]; !ok {
		return Destination{}, fmt.Errorf("%w: %s version %d", ErrUnsupportedVersion, event.EventType, event.EventVersion)
	}
	topic := event.EventType
	if route != "" {
		topic += "." + route
	}
	return Destination{Stream: event.Source, Topic: topic, PartitionKey: event.SubjectID}, nil
}

func validPhysical(value string) bool { return physicalPart.MatchString(value) }
