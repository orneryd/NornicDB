//go:build (!amd64 || nosimd) && !cgovulkan

package saga

func prepareOrderedFiLM(*elasticRecurrence) {}
