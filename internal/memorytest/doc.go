// Package memorytest holds the fixtures the memory package's two test
// packages share: the one beside its export_test.go hooks and the one in
// memory/test. It reaches a queue only through [messaging.Queue], so it
// needs none of those hooks.
//
// The package exports:
//
//   - [Failsafe], the bound on every wait for something that should happen
//   - [Jobs], a worker of one attempt that dead-letters to jobs.dead
//   - [Receive], which runs a worker's source on a queue until the test
//     ends, returning once it is receiving
//   - [WaitFor], which fails the test unless a condition holds within
//     [Failsafe]
package memorytest
