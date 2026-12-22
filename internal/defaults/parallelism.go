package defaults

import "runtime"

// Parallelism returns the base default parallelism level based on the number of
// available CPUs according to the running environment, for example, the number
// of allocated CPUs in a container.
func Parallelism() int {
	return runtime.GOMAXPROCS(0)
}
