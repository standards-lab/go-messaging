// Package memorytest holds the memory package's shared test fixtures: a
// worker, a runner for its source on a [messaging.Queue], and the bounded
// wait every test of it uses.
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
