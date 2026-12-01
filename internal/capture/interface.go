package capture

import (
	"context"

	"my-cdc/internal/models"
)

// Listener defines the common contract for capture (source) drivers.
type Listener interface {
	Start(ctx context.Context, url string, state *models.GlobalState) error
}
