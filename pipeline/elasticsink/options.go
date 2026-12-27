package elasticsink

type Option func(*elasticSink)

// WithMaxBulkActions limits the number of index and delete actions per request.
// Without this option Store sends one request. MustNew panics if n is not positive.
func WithMaxBulkActions(n int) Option {
	return func(es *elasticSink) {
		if n <= 0 {
			panic("max bulk actions must be positive")
		}
		es.maxBulkActions = n
	}
}

func WithIgnoreIndexNotFoundOnDelete() Option {
	return func(es *elasticSink) {
		es.deleteOptions.IgnoreIndexNotFoundError = true
	}
}
