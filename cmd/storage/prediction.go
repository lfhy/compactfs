package storage

import (
	"fmt"
	"strconv"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/codec"
	lfhflag "github.com/lfhy/flag"
)

type predictionOptions struct {
	mode       string
	sampleSize string
	ratio      float64
	entropy    float64
}

func (o *predictionOptions) flags(flags *lfhflag.FlagSet, prefix string) {
	defaults := codec.DefaultPredictionOptions()
	flags.StringConfigVar(&o.mode, prefix+"check", "worker", "check", defaults.Mode, "压缩预测：deflate、entropy 或 none")
	flags.StringConfigVar(&o.sampleSize, prefix+"sample-size", "worker", "sample_size", "128KiB", "每个 chunk 的分散取样上限")
	flags.Float64ConfigVar(&o.ratio, prefix+"deflate-ratio", "worker", "deflate_ratio", defaults.DeflateRatio, "样本输出/输入达到此比例时直接保存 raw")
	flags.Float64ConfigVar(&o.entropy, prefix+"entropy-threshold", "worker", "entropy_threshold", defaults.EntropyThreshold, "entropy 模式的跳过阈值，0 到 8 bit/byte")
}

func (o predictionOptions) build() (*codec.Predictor, error) {
	sample, err := cmdconfig.ParseBytes(o.sampleSize)
	if err != nil || sample <= 0 || sample > 64<<20 {
		return nil, fmt.Errorf("worker sample-size 必须在 1 byte 和 64 MiB 之间: %q", o.sampleSize)
	}
	return codec.NewPredictor(codec.PredictionOptions{Mode: o.mode, SampleBytes: int(sample),
		DeflateRatio: o.ratio, EntropyThreshold: o.entropy})
}

func (o predictionOptions) configuration() []byte {
	return []byte(fmt.Sprintf("[worker]\ncheck = %s\nsample_size = %s\ndeflate_ratio = %s\nentropy_threshold = %s\n",
		strconv.Quote(o.mode), strconv.Quote(o.sampleSize), strconv.FormatFloat(o.ratio, 'g', -1, 64),
		strconv.FormatFloat(o.entropy, 'g', -1, 64)))
}
