// Package mongotest starts MongoDB containers for tests.
//
// It imports nothing from this module, so every test package can use it,
// including the internal tests of internal/storage/mongodb.
package mongotest

import (
	"context"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
)

// Run starts a MongoDB container like mongodb.Run, with the data directory in
// memory.
//
// A test database never has to outlive its container, and keeping it off the
// disk takes journal flushes out of every write. On a hard drive each flush
// costs tens of milliseconds, and a single-node replica set waits for them in
// its election and in every replicated write: the node becomes primary seconds
// after mongodb.Run returns and index creation alone outlasts the tests' five
// second storage deadline.
func Run(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (*mongodb.MongoDBContainer, error) {
	opts = append([]testcontainers.ContainerCustomizer{
		testcontainers.WithTmpfs(map[string]string{"/data/db": "rw"}),
	}, opts...)
	return mongodb.Run(ctx, image, opts...)
}
