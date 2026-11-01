//go:build fpga_multialgo

package codec

import (
	"bytes"
	"context"
	"errors"
	"io"

	fpgagzip "github.com/lfhy/fpga-gzip"
)

const MultiAlgorithmSDKAvailable = true

func firmwareTransition(err error) bool {
	return errors.Is(err, fpgagzip.ErrFirmwareAlgorithm) || errors.Is(err, fpgagzip.ErrFirmwareIncompatible) || errors.Is(err, fpgagzip.ErrFirmwareSwitching)
}

func probeFirmware(ctx context.Context, user string) (FirmwareIdentity, error) {
	i, err := fpgagzip.InspectFirmware(ctx, user)
	return FirmwareIdentity{Algorithm: i.Algorithm.String(), Cores: int(i.Cores), Build: i.Build}, err
}
func encodeAccelerator(ctx context.Context, name string, raw []byte, dst io.Writer, hw fpgagzip.Hardware, options fpgagzip.Options) error {
	_, err := fpgagzip.CompressAlgorithm(ctx, name, bytes.NewReader(raw), uint64(len(raw)), dst, hw, options, nil)
	return err
}
