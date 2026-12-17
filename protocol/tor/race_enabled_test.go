//go:build race

package tor

// raceDetectorEnabled reports whether the test binary is built with -race.
// bine's Tor.Close waits only 300ms for the tor process to exit and races with
// its own Wait goroutine if that timeout fires; race-instrumented processes
// take about a second to exit on Windows, so the tor outbound test skips the
// close path under the race detector.
const raceDetectorEnabled = true
