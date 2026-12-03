module pkg.termer.net/streamfleet/example

go 1.27.4

require pkg.termer.net/streamfleet v0.0.0

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/redis/go-redis/v9 v9.24.1 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)

replace pkg.termer.net/streamfleet => ../lib
