package cmd

import (
	"testing"

	"github.com/lfhy/compactfs/codec"
	fpgagzip "github.com/lfhy/fpga-gzip"
)

func TestFPGAExplicitCoreSelection(t *testing.T) {
	opts := &mountOptions{codecName: "fpga", fpgaUserDevice: "/dev/xdma0_user", fpgaH2CDevice: "/dev/xdma0_h2c_0", fpgaC2HDevice: "/dev/xdma0_c2h_0", fpgaCores: 1}
	value, closeValue, err := localCodec(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer closeValue()
	if codec.MultiAlgorithmSDKAvailable {
		if _, ok := value.(*codec.MultiFPGA); !ok {
			t.Fatalf("versioned codec: %T", value)
		}
	} else if _, ok := value.(*codec.FPGA); !ok {
		t.Fatalf("single core codec: %T", value)
	}
	for _, count := range []int{-1, 5} {
		opts.fpgaCores = count
		if _, _, err = localCodec(opts); err == nil {
			t.Fatal(count)
		}
	}
	opts.fpgaCores = 4
	value, _, err = localCodec(opts)
	if codec.MultiAlgorithmSDKAvailable {
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := value.(*codec.MultiFPGA); !ok {
			t.Fatalf("versioned quad codec: %T", value)
		}
		return
	}
	if _, supported := any((*fpgagzip.Device)(nil)).(registerBankSelector); supported {
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := value.(*codec.FPGAGroup); !ok {
			t.Fatalf("quad codec: %T", value)
		}
	} else if err == nil {
		t.Fatal("old SDK silently accepted independent register banks")
	}
}
