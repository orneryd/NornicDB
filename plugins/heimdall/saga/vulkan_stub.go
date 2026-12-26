//go:build cgovulkan

package saga

import "errors"

func openGPU(int) (projector, error) {
	return nil, errors.New("SAGA Vulkan requires the default purego backend")
}
