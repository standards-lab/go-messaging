// Package memorytest holds the memory package's shared test fixtures: a
// worker, a runner for its source on a [messaging.Queue], and the bound on
// every wait.
//
// The package exports:
//
//   - [Failsafe], the bound on every wait for something that should happen
//   - [Jobs], a worker of one attempt that dead-letters to jobs.dead
//   - [Receive], which runs a worker's source on a queue until the test
//     ends, returning once it is receiving; it must be called inside a
//     [testing/synctest] bubble
package memorytest
