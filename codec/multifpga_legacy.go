//go:build !fpga_multialgo

package codec

import (
	"context"
	"io"

	fpgagzip "github.com/lfhy/fpga-gzip"
)

// The published v0.0.2 SDK has no generic transport. Keep ordinary builds
// reproducible against that release; local SDK workers enable fpga_multialgo.
const MultiAlgorithmSDKAvailable = false

func firmwareTransition(error) bool { return false }

func probeFirmware(context.Context, string) (FirmwareIdentity, error) {
	return FirmwareIdentity{}, ErrUnavailable
}
func encodeAccelerator(context.Context, string, []byte, io.Writer, fpgagzip.Hardware, fpgagzip.Options) error {
	return ErrUnavailable
}
